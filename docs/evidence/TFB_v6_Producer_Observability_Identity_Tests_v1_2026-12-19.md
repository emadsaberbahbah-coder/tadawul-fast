# Score v6 producer observability: registered identity tests v1

**Status:** DRAFT for registration, 19 Dec 2026. The contract requires these tests to be registered before PR1 is implemented.

Each test is offline and synthetic. There are no credentials and no network. Clocks, request ids, uuids, nonces and the worker token are fixed by the harness.

## The golden baseline

Before PR1, a harness records golden responses from `main` at `82b0d404`. It calls `routes.analysis_sheet_rows._analysis_sheet_rows_impl` with fixed clocks and ids, synthetic candidates and a synthetic engine. The golden responses cover every dispatch path:

| Case | Dispatch path |
|---|---|
| G1 | Root candidate selected |
| G2 | Advanced candidate selected |
| G3 | Core adapter selected |
| G4 | A quality tie between candidates, resolved by the existing order |
| G5 | Engine instrument mode |
| G6 | Fail-soft rows |
| G7 | Emergency fallback (the core raises) |
| G8 | Compact shape |
| G9 | `schema_only` |

Each case is run on the four market pages and Top 10, with a 25-symbol batch built from the production batch shape: 115 columns, mixed asset classes, a settlement tag, a fallback row and a duplicate symbol.

The golden responses are pinned as the SHA-256 of each canonical response (sorted keys, compact separators, ASCII) in `tests/test_v6_receipt_identity_golden.py`: 45 digests, one for each case on each page. The harness is stable across hash seeds and test orders, including the whole suite (it pins the route's `CORE_ENGINE_SOURCE` module global, which other tests rewrite and the emergency fallback writes into `meta`). A golden response is up to about 0.8 MB, so the responses themselves are not committed. PR1 may not change the harness or the digests.

## The tests

| Id | Test | Required result |
|---|---|---|
| I1 | Legacy caller, no header, with PR1 installed and the flag off **and** on | The response is byte-identical to the golden file, as canonical JSON, for every case |
| I2 | Opt-in caller, flag on, key set | The response with `meta.producer_receipt` and `meta.producer_receipt_status` removed is byte-identical to the golden file. The receipt verifies, and covers E1-E3, both digests, the batch times, the full section-5 context and the delivered output |
| I3 | Scoring and settlement, on the engine directly | `_compute_scores_canonical_first` and `_f7_settle_pass`, with the collector unset or set and the provenance flag off or on, give identical scores, recommendations, penalties, settlement output and selected pass. The exceptions are the internal `_meta_scoring_provenance` key, which projection drops, and the scorer's two wall-clock stamps (`scoring_updated_utc`, `scoring_updated_riyadh`), which differ between any two runs |
| I4 | Publication | Typed cells, ordering, `rank_overall`, Top 10 and decision fields are identical between the golden file and every PR1 run, on all four pages and Top 10 |
| I5 | Provider activity | A counting fake provider layer behind the real engine factory shows identical calls (every quote fetch by provider and symbol, every enrichment, fundamentals, history, snapshot and news call), cache hits, misses and writes, and single-flight leads and joins, on against off, over a full synthetic sync of all four pages, cold then warm. Retries and quota units are provider-internal, so the calls into the fake layer stand for them |
| I6 | Cache and concurrency | Cold, warm (cache hit), snapshot-filled, and two simultaneous callers (one opted in, one not, joining one single-flight factory, in both orders): outputs identical. Each receipt classifies its rows correctly; a row scored in the other caller's task is `cached_stamped` or `cached_unstamped`, never `scored_here`. (No path publishes a snapshot row as such: snapshots only fill gaps before scoring, so a snapshot-filled row is scored in the request) |
| I7 | Failure injection | A missing receipt, a signing exception, a corrupt key, an invalid or oversize context, and a store outage (simulated for PR2): the business payload equals the golden file and the status names the failure. A failure never raises into the route |
| I8 | Evidence integrity | A verifier fixture rejects each of the following: an altered cell; an altered `rows_matrix` with `row_objects` unchanged (the reviewer's case); a duplicated receipt; a replayed nonce; a receipt swapped between batches or pages; a missing row; a wrong key id; a wrong request digest |
| I9 | Timing and memory | The amendment-1 budgets: T1 under 0.1 ms off; T2 p95 at most 60 ms on the CI runner for the synthetic 25-row page with 125 scoring events (pass 1 and four settlement passes); M1 peak at most 8 MiB, and retained growth under 1 MiB over 300 consecutive opt-in requests through the receipt path (open, collect a 25-row batch, finish) after full-route requests have warmed it; M3 at most 512 KiB; the M2 stamp at most 2 KiB |
| I10 | Privacy | With the flag on, captured logs, the error bodies of every failure case and the emergency fallback contain no receipt field, no key, no context value and no input record |

## Required fixtures

- **Production batch shape.** 25 symbols, as the sync sends them (`TFB_SYNC_SYMBOL_BATCH_SIZE` 25), on each market page.
- **Recovery path.** A batch retried after a transport failure: each attempt has its own receipt, the transport-attempt field differs, and the second receipt classifies its rows as `cached_*` where the cache served them.
- **Mixed-worker deployment.** Two worker tokens and two boot times in one synthetic sync. Each receipt names its own worker, and E1 never mixes within a batch.
- **Near-deadline run.** A batch near the route's proxy timeout (set to 1 s), with the provider time under it and over it: timeout and partial-publication decisions are identical on against off.

## Registration rule

These ten tests, the harness and its 45 digests are registered together. PR1 adds code and its own unit tests, and passes these unchanged.

A test changes only by a dated amendment that ChatGPT approves. A test that fails blocks PR1. The registered tests are never weakened to pass.
