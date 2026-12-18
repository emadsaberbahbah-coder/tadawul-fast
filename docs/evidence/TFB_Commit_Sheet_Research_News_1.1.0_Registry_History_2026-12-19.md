# Commit sheet: research_news 1.1.0 and the versioned source registry (1.1.0)

Date: 19 Dec 2026 (UTC). Branch `claude/news-registry-1.1.0`. Research only: nothing here scores, ranks, trades or changes a page.

## What the owner asked

On 18 Dec the owner asked for news on every symbol from every kind of source, with daily learning. He also pasted two lists of free news sites. This change is the first step: a reviewed registry that says which of those sources may be collected, and how.

## Rulings (ChatGPT, outside reviewer)

**First ruling: FREEZE WITH AMENDMENTS.**
- **Q1, versioning.** Each registry version is an immutable file pinned by SHA-256 in `REGISTRY_HISTORY`. The 1.0.0 file stays byte-identical.
  - New collections use only the current version.
  - An earlier run verifies against the version it recorded.
  - An unknown hash fails.
  - A missing or damaged pinned file stops publication.
  - A permission that was later revoked never authorises new collection.
- **Q2, source decisions.**
  - Federal Reserve Board: approved, raw_permitted.
  - BIS media releases, central bankers' speeches and Data Portal release notices: approved, metadata_only, with external AI disabled.
  - Treasury: pending.
  - IMF: hold.
- **Q3, FRED: hold.** Its 2024 terms prohibit putting FRED content into any database, archive or cache. No owner key is requested.
- **Q4, the evidence a publisher needs before approval:**
  - quoted permission;
  - a separate decision for each use (automated access, retained fields, retention, analytics, external AI, display);
  - a robots check of the exact host and path;
  - metadata only;
  - external AI off by default;
  - a review deadline;
  - attribution.
- OilPrice and Barchart move to hold.

**Second ruling, on SHA-256 `d0466fc0088713e0e364ca8001687d03b74f09e40c396f7b903feca1533248dd` at commit 68736461: FREEZE CONFIRMED.**
- 33 sources: 7 approved, 13 pending, 13 hold.
- All 13 approved feed URLs match the official directories.

## Files

| File | SHA-256 | Note |
|---|---|---|
| `config/research_news_sources_v1.json` (1.0.0) | `ed08a50b3eefd538b3ec4b3145900bb294fcb061becd4db556ae5f535a242ddd` | unchanged; verifies runs recorded under 1.0.0 |
| `config/research_news_sources_v1_1_0.json` (1.1.0) | `d0466fc0088713e0e364ca8001687d03b74f09e40c396f7b903feca1533248dd` | new runs bind this version |
| `config/research_news_v1.json` (1.0.0) | `f30916a85ef038095e896d3b391ed21910d902c03df139254548ba0cd42dc56f` | unchanged |

## Code: `scripts/research_news.py` 1.1.0

- **`REGISTRY_HISTORY`** maps each SHA-256 to its version and immutable file. The current version must be in the history.
- **`check_conventions`**
  - verifies the conventions, the current registry and **every** pinned file;
  - requires the **current** registry to approve the provider as metadata_only;
  - suspends new collection when the provider's entry is past its `review_by` (or that date is not a date). The provider's entry has no `review_by` today.
- **`verify_origin`**
  - loads the registry the run recorded;
  - fails for a hash outside the history;
  - fails when that version did not approve the provider;
  - fails when the run's source rows are not that version's.
  - A damaged pinned file raises `Stop`, so the run stops instead of storing a duplicate.
- **`source_rows`** builds the source rows for a run and for verification alike.
- Collection itself is unchanged: same provider, same metadata-only fields, same budget.

`verify_deployment.py` now lists `research_news 1.1.0`. A comment in the workflow explains the versioned registry. The workflow's behaviour is unchanged.

## Notes the reviewer asked to record

1. **BLS** keeps its 1.0.0 permissions. Its evidence is the 1.0.0 `terms_url`, notes and review date, not a new `evidence` block. 1.1.0 only adds its official feed endpoints and the Q4 fields.
2. The **BIS statistics** `evidence.clause` summarises the Data Portal terms (use is unrestricted on the listed conditions). It is not a verbatim quote.
3. All 13 endpoints are `validated: false`. Pre-activation validation records, outside the immutable registry:
   - for each endpoint: HTTP status, content type and XML parse;
   - for each host: robots.txt status and the User-Agent rule.
4. `bls_latest.rss` overlaps the individual BLS release feeds. One release seen in several feeds is one underlying announcement (N3), never several.
5. FRED is out of the build order. Direct official sources (Board H.15, Treasury rates, BLS) are reviewed endpoint by endpoint instead.
6. Publishers with no verified terms page have `terms_url: null`, as `t5_publisher_rss` did in 1.0.0. OilPrice is held on the reviewer's reading of its terms; that page was not reachable from this session.

## Tests

`tests/test_research_news.py` has 7 new W0b tests and 3 updated ones.

| Area | What the tests cover |
|---|---|
| History | every version pinned; 1.1.0 keeps every 1.0.0 decision |
| Pinned files | missing, damaged, or the current version outside the history |
| Withdrawal | a later withdrawal is not overridden by history |
| Old runs | a run recorded under 1.0.0 still verifies, and its item is not stored again by a 1.1.0 run |
| Bad runs | unknown hash, 1.1.0 rows under the 1.0.0 hash, a changed source row, and a version that withdrew the provider (each isolated: digests and manifest re-sealed) |
| Damaged file during verification | stops |
| Review date | past `review_by` suspends new collection while the run recorded under that version still verifies; a `review_by` that is not a date also suspends |

- The news suites (the main suite and four review files, unchanged) pass: 152 tests.
- Mutations: 9 of 9 were killed (history check, row check, review-date bounds, current-in-history, pinned-hash check, recorded-registry read, provider approval, current-hash rows).
- Lint is clean. Workflow audit: errors=0, warnings=0.

## Not in this change

- No collector for the new feeds yet. That is the next build: one RSS/Atom collector for the approved Board, BLS and BIS feeds, under the same evidence rules, after pre-activation validation.
- No live-system change and no workflow dispatch.
