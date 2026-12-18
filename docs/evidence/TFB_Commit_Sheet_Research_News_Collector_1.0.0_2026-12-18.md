# Commit sheet — research news collector 1.0.0 (news programme N9 step 2)

Date: 18 December 2026
Script: `scripts/research_news.py` 1.0.0
Workflow: `.github/workflows/research_news.yml` 1.0.0 (21:37 UTC daily; `TFB_RESEARCH_NEWS` on by default)
Conventions bound by SHA-256:

| File | Version | SHA-256 |
|---|---|---|
| `config/research_news_v1.json` | 1.0.0 | `f30916a85ef038095e896d3b391ed21910d902c03df139254548ba0cd42dc56f` |
| `config/research_news_sources_v1.json` | 1.0.0 | `ed08a50b3eefd538b3ec4b3145900bb294fcb061becd4db556ae5f535a242ddd` |

Review history: first head `0ea24402`. ChatGPT answered HOLD with R1–R7 and Q1–Q4, and gave the regression file
`tests/test_research_news_review_0ea24402.py` (SHA-256 `9929d4102bc3a816f572d2336ef7a4171cf7782826b0ea064736011d7315820c`,
added unchanged). Codex raised three findings, which are covered by R1, R4 and R5. Second head `2570e70b`: HOLD with
R1–R6 and the regression file `tests/test_research_news_review_2570e70b.py` (SHA-256
`4d119b26da2a076fef6d1bd715a07d2dd9098655dab00418f695667562e80857`, added unchanged). The ledger was approved as an eighth
operational table, and metering dry runs was approved. Third head `30e27797`: HOLD on R3 and R4, with the regression file
`tests/test_research_news_review_30e27797.py` (SHA-256 `53d3aa3b614cc803c71cbcc024d7313ea90ea0baa24d1c90f0e8b3ff66a486b6`,
added unchanged). Fourth head `47b6fc8d`: HOLD with four corrections, the regression file
`tests/test_research_news_review_47b6fc8d.py` (SHA-256 `5df1528b0a18907f1f42f3478acc5e2df252593d589a548fa929bd59cc62003f`,
added unchanged) and a suggested patch. The corrections were implemented to the same effect; all 145 tests pass.

## What it does

1. **Pins.** Both frozen files must match their SHA-256. The registry entry `eodhd_news` must be `approved` and
   `metadata_only`.
2. **Bound list first (N2).** The bound list is the newest research names list: US common stocks of tier 1 that are
   not delisted (5,821 names in `rl-20261217T072551Z-d20c92bb`). The scope is labelled as a provisional first stage
   (Q1). The count of active tier-2 names left out is recorded as a coverage gap. `--limit` is allowed only on dry
   runs (R4).
3. **Metered before any news request (N8, R3).**
   - The provider's counter must be a verified counter. Its date must exist, be valid and not be in the future, and
     no number may be negative. A counter dated an earlier day counts as spent.
   - The news ceiling is 10% of the allowance per UTC day, across all runs. It is kept in the ledger
     `research_news_budget`, an operational table outside the seven evidence tables.
   - Each run writes a reservation and reads it back before its first request. The unspent part is released after
     collection. An interrupted run keeps its reservation.
   - Dry runs are metered too.
   - Nothing is spent after UTC midnight.
   - The provider guard also counts the reservations of other runs still open, which are not yet in the provider's
     counter. A closed run's spend is already in the counter, so it is not counted again. Every run that reserved
     writes a closing entry, even with nothing unspent.
   - After its reservation, a run reads the day's ledger and a fresh provider counter again. If the news total passes
     the lower of the planned and the refreshed ceilings, or its reservation plus the other open ones passes the
     provider guard, it gives its reservation back and spends nothing.
   - With no headroom, a write run still records every bound name as `budget_skipped`.
   - Requests share a 600-per-minute throttle. The throttle is passed before the meter is charged, so a request never
     goes out after the day its charge belongs to.
   - A provider `Retry-After` (delta-seconds of any length, or an HTTP date) pauses every name, up to 120 s. A longer
     one suspends all further requests of the run and is never shortened. Leading zeros are stripped; more than five
     digits remaining counts as beyond the storage range.
   - The throttle never holds its lock while sleeping, and it checks suspension and timing again after every wake.
   - Only validated seconds (up to a day) are stored, never the header's text.
4. **Collection.** Each name is asked for the window from D−1 to D (UTC dates; a collection date is not a trading
   session). The request uses `direction=1` and offset paging. A full page of 100 is followed, up to 5 pages. Every
   attempt is its own fetch row.
5. **Coverage only for complete, valid answers (R5).**

   | Answer | Status |
   |---|---|
   | Valid empty list | `none_found` |
   | Valid items only | `found` |
   | No valid entry (malformed, wrong code, out of window, invalid time or URL) | `failed` |
   | Valid items together with rejected entries | `partial` |
   | A page after the first fails | `partial` |
   | A full page that adds no new item | `partial` |
   | More than 5 full pages | `partial` |

   A malformed link, an impossible offset, a date that cannot be converted to UTC, or an unpaired surrogate is
   rejected for its own entry and never aborts the sweep. An answer with more entries than the limit is not the page
   asked for. A full page with nothing valid stops paging.
6. **Metadata only.** Only the permitted fields are kept, so the article body leaves memory with the answer. The
   provider's sentiment is kept apart (N6).
7. **Point in time (R1, R6).**
   - Within a run, a revision comes from its earliest receipt and keeps that receipt's response SHA-256 and fetch id.
     Each fetch row lists the revisions it returned.
   - A revision stored by a committed run (one whose run row exists) is never stored again, so its `first_seen_at`
     stays its first. The lookup is durable, not a time window.
   - Orphans of an interrupted run are not trusted.
   - A known revision suppresses storage only when one of its origin runs verifies whole: one run row, its
     `manifest_sha256` (over every other field of the row, `news_run` included), its report hash, this version's
     pins, a bound-list SHA-256 and count equal to its coverage rows, and every evidence digest equal to the tables
     as read back now. Otherwise the revision is stored again (recovered). Only origin runs of revisions met in the
     current sweep are verified.
   - A verification read that fails is not taken as damage. The run stops before publishing, and the calls already
     made stay charged.
   - `decided_at` is sampled after collection.
   - Clusters use a Unicode-aware normalised title (`title-2`).
8. **Publication.** The order is sources, fetches, items, matches, clusters, coverage. Each table is read back and
   compared (row count and digest). Only then is `research_news_runs` written, and it is read back too.

## Operational scorecard (private, N7 and R7)

The scorecard is kept in the run row only:

- statuses;
- collection coverage;
- news availability: found / (found + none_found);
- latency median (`statistics.median`) and p90, from stored new revisions with a precise time; unknown times are
  counted;
- items returned, distinct revisions, new revisions and the duplicate rate;
- rejected entries;
- the attempt-level failure rate: an attempt counts as complete only when it is accepted, nothing is rejected, it is
  within the limit and it is not a replay.

Metrics that need reviewed evidence (matching precision, entity recall, cluster precision) are listed as
unavailable.

## Public surface (R2)

The log and the uploaded report hold a counts-only view: collection date, bound count, statuses, attempts, items
returned, new revisions, recorded or not, run id and version. They contain no scorecard, account counter, list id,
symbol, title, link or key.

## Tests

- `tests/test_research_news.py`: 52 tests.
- `tests/test_research_news_review_0ea24402.py`: 37 tests from ChatGPT.
- `tests/test_research_news_review_2570e70b.py`: 22 tests from ChatGPT.
- `tests/test_research_news_review_30e27797.py`: 18 tests from ChatGPT.
- `tests/test_research_news_review_47b6fc8d.py`: 16 tests from ChatGPT.

All 145 are offline. Mutation check: 72 guards were removed one at a time, and 71 were caught. The survivor is the
explicit single-run-row check in `verify_origin`, which is layered behind reading the evidence only for a single row.

## Rulings applied

- **Q1.** Tier 1 is the provisional first stage. Tier 2 is recorded as a gap, and funds are outside version 1.
- **Q2.** Seven days is not an authority for deduplication; the committed-revision lookup is durable.
- **Q3.** A date without an offset is kept with precision `unknown` and left out of latency.
- **Q4.** The reviewed transport is reused for 1.0.0, with `Retry-After` captured around it.

## Not done here

- No score, page, decision or AI classification (Q5).
- No other source.
- No predictive claim.
