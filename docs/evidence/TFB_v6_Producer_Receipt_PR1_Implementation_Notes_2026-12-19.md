# Score v6 producer observability: PR1 implementation notes

**Status:** for ChatGPT's implementation review, 19 Dec 2026. PR1 is rebuilt on `main` after the preparation PR (#1319) was approved and merged (`5f651bc6`). Nothing is deployed, no flag is on, and there is no secret. The earlier #1320 results (heads `1bfbbd56`, `4cb586a9`) were preliminary and are superseded by this rebuild.

PR1 implements the design in `TFB_v6_Producer_Receipt_PR1_Design_2026-12-19.md` (sections 7 and 8 govern where they change sections 2 to 6) against:
- the frozen contract `TFB_v6_Producer_Observability_Acceptance_Contract_v1_2026-12-19.md` (SHA-256 `0942755a…3903`);
- amendment 1 of the budgets (`TFB_v6_Producer_Observability_Freeze_and_Amendment_1_2026-12-19.md`, Part B);
- the registered identity tests v1 with amendment 1.

No threshold was chosen or changed on the basis of results.

## 1. What PR1 changes

| File | Change |
|---|---|
| `core/producer_receipt.py` (new, 1.0.0) | Flags, key handling, E1 and E2 identity, the configuration allowlist and source manifest, the request collector, the unique score resolution, the provenance side table, the effective-request binding, the receipt builder and the reference verifier. Standard library only |
| `routes/analysis_sheet_rows.py` | The handler body moved verbatim into `_analysis_sheet_rows_serve`. Without the opt-in header the old body runs exactly as before (one header read). With it: decoded query checked, effective request bound, session opened, collector set, served (the legacy envelope checked before the compact cut; the emergency fallback marked), collector reset, receipt or status attached; any failure before the response abandons the session (A7). **The version string stays 4.9.0** (section 3.1) |
| `core/data_engine_v2.py` (5.169.1 → 5.170.0) | The hooks of section 2 |
| `core/secret_redaction.py` | `TFB_PRODUCER_RECEIPT_KEY` added to the credential names |
| `scripts/verify_deployment.py` | Pins engine 5.170.0 and the new module 1.0.0 |
| Tests | `tests/test_v6_producer_receipt.py` (new); engine version pins moved in place; the redaction-boundary test learns the moved handler; the manifest-pin test maps the new module |
| `ci.yml` 1.1.212 | Runs the new tests in the data engine job; the 300-request M1 run is its own step (40-minute step limit) and that job's limit goes from 30 to 55 minutes (section 4) |

## 2. Engine hooks as built

Every hook reads `_PR_CURRENT()`, one ContextVar read, which is None unless the analysis route set a collector for an opted-in request. The provenance hooks run only with `TFB_PRODUCER_PROVENANCE` on (read once per process).

1. **`_compute_scores_canonical_first`.** Captures the scorer input exactly as received (canonical copy and digest) before `core.scoring.compute_scores`; records the path (`canonical`, `canonical_failed`, `local_fallback`, `holdback`), the output and replay digests, the effective weights (7.3), and, after the patch is written into the row, the five scored fields **as written** (the evidence the published score is resolved against). With provenance on, a stamp is held for the scoring task; nothing is written into the row.
2. **The enriched-quote factory** carries a held stamp to the copy that `_apply_page_row_backfill` makes before caching.
3. **`MultiLevelCache`.** With provenance on, every write gets a generation number, held in the cache's own map beside the value, and a stamp the writing task holds for that exact object (with unchanged scored fields) is bound to that generation. `get_entry()` returns the value and the generation of the entry actually returned; only an opted-in request uses it.
4. **The cache-hit return** records a `cache_hit` event with the cache-key digest and the generation; the stamp attached is the one bound to that generation, never one found by values.
5. **`SingleFlight.do`.** A joiner records a `join` event with the cache key and generation the leader's task wrote and shared.
6. **`_f7_settle_pass`.** Marks the published and shadow trajectories, and records the publication choice where it returns the row: `pass1`, `settled` (pass k), `holdback` or `unresolved_publish`.

## 3. Departures from the design, and why

### 3.1 The route's version string is unchanged

`version` is a field of every analysis response, and I1 requires a caller without the header to get the pre-PR1 response byte for byte. The deploy stays identifiable: `scripts/verify_deployment.py` pins `core.producer_receipt` 1.0.0 and engine 5.170.0, and each receipt's source manifest carries the SHA-256 of the route file.

### 3.2 The cache witness is not served in PR1

The T2 rehearsal's cache witness (budgets protocol, *Rehearsal*) needs a response header. It lands in a follow-up before the rehearsal, under its own review. In PR1 the ask value `witness` gets the existing `unsupported_version` status. Nothing else depends on it.

### 3.3 A replay digest beside the output digest

`compute_scores` stamps its patch with the wall clock (`scoring_updated_utc`, `scoring_updated_riyadh`). Each canonical event carries `output_sha256` (full patch, in the evidence) and `output_replay_sha256` (without those two fields). Replaying the recorded input through the pinned scorer reproduces the replay digest; the tests check it on every canonical event of a 25-row batch.

### 3.4 A receipt is refused rather than leaking a credential

Before signing, the builder looks for every configured credential value and the signing key in the uncompressed evidence and the receipt. A hit means no receipt and the status `failed:SecretInReceipt`; a redacted input would no longer replay.

### 3.5 Which evidence a row resolves to

`_classify` follows identity-test amendment A5. A blank overall score is `unscored`. With a recorded settlement choice, only that choice's events are candidates (`pass1`: the last pass-1 event before the choice; `settled`: the published run's pass k; `holdback` with a published score: `unresolved`). Candidates match only when every published scored field equals the recorded *written* value; a cached row matches only through the stamp of its own generation. Two items are the same evidence only when they record the same input and output digests. One item: `scored_here`, `substitute_scorer` (a local-fallback event) or `cached_stamped`. None: `unresolved`, or `cached_unstamped` for a cache hit or join with no stamp. More than one: `unresolved` (`ambiguous_evidence`). Each row entry names the event it resolved to (`evidence_seq`).

### 3.6 The emergency fallback

The route marks the session when its emergency fallback serves the request: the collector is cleared and closed, there is no receipt, and the status is `not_qualifying:emergency_fallback`.

### 3.7 The server's receipt time

The server's measured receipt time is signed inside the receipt (`timing.receipt_build_us`), so exactly the two registered meta keys are added (section 7, item 5). PR2 reads it for A8's diagnostic.

## 4. The registered tests in PR1

| Registered test | Where (`tests/test_v6_producer_receipt.py`) |
|---|---|
| I1 | `test_i1_*`: all 45 golden cases with the flag on and no header (canonical digests). `test_a3_*`: all 45 through the FastAPI endpoint with the flag on, and with provenance on (HTTP-byte digests) |
| I2 | `test_i2_*`: all 45 opted in; each stripped response equals its canonical digest and each receipt verifies; G7 gets `not_qualifying:emergency_fallback` and no receipt (A1) |
| Status-only opt-ins | 20 cases: flag off, missing or short key, missing or bad key id, unsupported version, every kind of bad context |
| I3 | `test_i3_*`: scoring, holdback and settlement identical with the collector unset or set and provenance off or on; nothing written into a row; the written fields recorded; the captured input replays; the effective weights sum to 1 and reproduce `overall_score_raw` within 0.01 |
| I4 | `test_i4_*`: publication identical off and opted in on all five pages |
| I5, A6 | `test_i5_*`: four pages × 25 symbols, cold then warm, every counter identical on and off (the generation-aware cache read counted as a read). `test_i5_a6_*`: the **real** EODHD provider module beneath an `httpx` mock transport, with scripted transient 429 and 503 answers so the provider's own retries run. HTTP attempts per endpoint and symbol, retries, the provider's own quota units (`_budget_used`, charged per attempt), circuit-breaker state, cache hits, misses and writes, and single-flight leads and joins are identical on and off |
| I6, A5 | `test_i6_*`; `test_a5_s1_to_s4_*` on the real `get_sheet_rows` external-rows merge path (S1 to S3 `unresolved` with the old score published; S4 `scored_here`; rows identical on and off); `test_a5_s5_*`; `test_s6_*` (six orders, including TTL and cap eviction and a rewritten key); `test_s7_*` (observe, enforce outside scope, enforce inside scope, unchanged settlement in both modes); `test_a5_no_provenance_field_on_any_surface` (sheet-rows legacy and compact, both enriched-quote interfaces, cache entries, snapshots) |
| A11 | `test_a11_*`: same body with two query strings; a body value the query cannot override; a header-authenticated request with an unused query token; the six unsupported forms |
| Ruling (a) | `test_ruling_a_*`: a compact receipt records the pre-compaction check; an inconsistent legacy envelope makes the compact receipt inconsistent |
| I7, A7 | `test_i7_*`: signing exception, failing build, oversize, credential in the receipt, failing session open, HTTP error with the collector reset. `test_a7_*`: a cancelled request, an interruption past the fallback, and a client disconnect through the ASGI endpoint: no receipt is built and the collector holds nothing afterwards (`abandon()`) |
| I8 | `test_i8_*`: altered cell, altered matrix, duplicated receipt, replayed nonce, swapped pages and batches, missing row, wrong key id or key, wrong request digest, altered coverage and evidence |
| I9 | T1 off path; T2 CI micro-benchmark (p95 at most 60 ms); **T2 paired complete requests** (5 + 50 pairs, alternating, the cache restored and its digest compared before every request, no pair dropped); M1 peak; **M1 on every one of 300 complete requests** (each at most 64 KiB, total strictly under 1 MiB, cache digest unchanged); M2 stamp size; **M3** as served bytes opted-in minus legacy |
| I10 | `test_i10_*` |
| Fixtures | recovery path, mixed workers, worker change inside a batch, near-deadline batch |

The M1 run takes about 4 s a request under tracemalloc (the route's own schema normalization dominates), so it runs as a separate CI step.

## 5. Measured while building (two-core runner)

| Measure | Value |
|---|---|
| Receipt build, canonical form and signature, 25 rows, 125 scoring events | p95 about 18 ms (budget 60 ms) |
| Complete request, 25 symbols, warm cache, legacy and opted in | about 0.55 s each, dominated by the route's normalization |
| Served bytes, 25 rows, warm | 816,748 legacy, 875,677 opted in |
| Retained memory per complete opted-in request, after warm-up | about 100 to 200 bytes |

## 6. Questions for the reviewer

1. Is deferring the cache witness (3.2) to a separate PR before the rehearsal acceptable?
2. Is the CI arrangement for the 300-request M1 run (section 4) acceptable?

## 7. Revision after ChatGPT's implementation review (HOLD at `32e49dda`)

ChatGPT accepted both departures (the cache witness in a separate PR before the rehearsal; the dedicated M1 step and the 55-minute job). Its independent regression file is added unchanged as `tests/test_v6_receipt_review_32e49dda.py` (SHA-256 `1c56b131…7375`, 25 tests). All 25 pass, and it runs in the data engine step with the PR's own tests.

| # | Finding | Change |
|---|---|---|
| 1 | Attribution: an unstamped winning row borrowed a discarded candidate's stamp; restored snapshot rows were credited with discarded scoring inputs | Evidence is bound to the selected candidate and to the published row. (a) The route labels each candidate (root_proxy, advanced_proxy, adapter) for an opted-in request; child tasks inherit the label, every event carries it, and only events of `selection.best_source` (or outside any candidate) can be evidence. (b) Events and stamps record the scored object's identity fields (its price); evidence matches only when the published row's price equals it. The S6 helper now classifies with every event of the symbol |
| 2 | An unresolved settlement became verifiable through a cache hit or a join | The publication choice, pass and conflicts are written into the stamp of the published object for every leader, opted in or not (`stamp_choice`); a reused `unresolved_publish` keeps its `settlement_unresolved` conflict, and a reused holdback is `unresolved` |
| 3 | A substitute scorer claimed baseline execution; workers with different import-time thresholds shared a configuration digest | Each scoring event and stamp records whether the callable the engine invoked is `core.scoring.compute_scores` from the loaded file; otherwise `scorer_callable_not_baseline`. Weights that do not reproduce `overall_score_raw` give `weights_contradict_raw`. The scorer's own insufficient-input fallback is recorded as `status: insufficient_inputs`, with no contributing weights. The configuration manifest adds the scorer's import-time `_CONFIG` and `_HORIZON_DAYS_CUTOFFS` |
| 4 | A11: nested credentials reached evidence; hashing before authentication; two query encodings shared a digest | The route runs the core's own authentication check first and raises its same 401 on denial (one check, nothing hashed). Request values are validated recursively before hashing: scalars or flat lists of scalars only. `query_sha256` is the digest of the original query bytes |
| 5 | I2: a third meta key | `producer_receipt_elapsed_us` is gone; the receipt time is signed inside the receipt, so tampering fails verification |
| 6 | A7: a disconnect after the body still produced a receipt; a late child task repopulated an abandoned collector | Before building, the route checks `request.is_disconnected()` and abandons on disconnect. A closed collector refuses every write (events, records, errors, written fields) |
| 7 | M1 peak 9.75 MiB; M3 524,336 bytes | The evidence map is streamed record by record into SHA-256 and zlib (never held whole), with the credential check per record. The oversize check uses the bytes the receipt adds to the served JSON (as FastAPI encodes it), not the canonical size |
| 8 | Benchmarks | Nearest-rank p95 takes observation `ceil(0.95 n)` (the 24th of 25). T2 and M1 freeze the stamps' clock too and assert complete coverage (`cached_stamped` = 25) on every opted-in request |


## 8. Revision after ChatGPT's re-check (HOLD at `966b22b0`)

ChatGPT accepted the unresolved-settlement reuse fix, the callable checks, the two-key response identity, the signed timing, the M3 response-byte accounting, nearest-rank p95 and the stamp-clock fix. Its second regression file is added unchanged as `tests/test_v6_receipt_review_966b22b0.py` (SHA-256 `b1ab7798…b4e2`, 21 tests, final newline kept). Both review files pass in full (25 + 21) and run in the data engine step.

| # | Finding | Change |
|---|---|---|
| 1 | Attribution: equal price and score from a discarded candidate or an older stamped duplicate still credited the winner | Resolution is bound to what was served, not to values. Each time the engine served the symbol to the selected candidate (its own fresh fetch, a cache hit, a join) is one serve. A fresh serve's evidence is the scoring the served object carries **by object lineage** (the collector maps the object that received the scored fields, carries the mapping to the backfill copy, and records it when the factory serves the object); a hit or join's evidence is the stamp of the generation returned. Every serve of the symbol must name the same evidence; a serve without evidence, or two different items, leaves the row `unresolved` (`ambiguous_serves`). A row scored but never served is `unresolved` (`no_serve`). The S6 helper classifies with every event of the symbol, one collector per request |
| 2 | `weights_contradict_raw` and `unreplayable_inputs` became verifiable on reuse | Such a scoring is never stamped (nor one by a substitute scorer), so a hit or join can only be `cached_unstamped` |
| 3 | Cached configuration digest; flow and candle settings missing | Stamps record the configuration at scoring time (no cached digest). The allowlist adds `TFB_FLOW`, `TFB_CANDLE_STRUCTURE` and `TFB_CANDLE_STRUCTURE_STSIGNAL`, and the effective readings add the engine's resolved flow and candle-structure flags |
| 4 | With the receipt module unavailable, a legacy request lost its rows | The route's candidate labelling checks that the module is present before reading the collector |
| 5 | A11: a credential inside `response_shape` was hashed; two authentication checks | The original body (with `response_shape`) is validated before anything is hashed. Opted-in requests authenticate exactly once: the wrapper runs the core's check and the core skips its own only for that request (`auth_checked`); every other request authenticates in the core as before |
| 6 | A7: cancellation during the disconnect check | The disconnect check runs inside the abandonment block |
| 7 | M1 peak with incompressible evidence; stamp size after settlement metadata | Evidence compression stops as soon as the compressed size alone (base64) cannot fit, with the status `oversize`. A stamp that exceeds 2 KiB after its settlement metadata is dropped |
| 8 | Insufficient-input marker matched by substring | The scorer's own sufficiency rule decides (at least two weighted parts, or 0.40 of weight) |

Also: the duplicate pre-compaction check is skipped for a legacy response (the output section performs the same check on the delivered envelope), and the paired T2 run pauses garbage collection while each request is timed (collected before each one), the same for both requests of a pair.


## 9. Revision after ChatGPT's third review (HOLD at `f3ec0ea7`)

ChatGPT accepted the module-unavailable guard, the original-body validation with a single authentication, the exact insufficient-input rule, the cancellation case, the post-settlement stamp size check, the M3 accounting and the symmetric GC pause. Its third regression file is added unchanged as `tests/test_v6_receipt_review_f3ec0ea7.py` (SHA-256 `c9c60c0a…6a63`, 24 tests, final newline kept). All three review files pass in full (25 + 21 + 24) and run in the data engine step. The frozen thresholds are unchanged.

| # | Finding | Change |
|---|---|---|
| 1 | Attribution after discarded reads: a post-fetch failure on the external-rows merge path still credited the snapshot rows; the instrument fallback borrowed the rejected root proxy's evidence | **Attempts.** The engine wraps the external-rows quote fetch in an attempt (`begin_attempt` / `end_attempt`); events inside it name the attempt, and if the merge raises after the fetch the attempt is discarded (`discard_attempt`) and none of its events is evidence, so the rows served from the snapshot path are `unresolved`. The served-fresh record is written after the final successful merge (after `_store_sheet_snapshot`). **Instrument label.** The route labels the instrument-mode fallback call `instrument`; in `instrument_mode` dispatch only `instrument` events count, never a rejected proxy's reads or stamps |
| 2 | Duplicate attribution depended on read order (only the first item's provenance was checked) | The evidence identity of every serve now includes its provenance: configuration at scoring time, executing callable, proof completeness, settlement choice and conflicts. A fresh scoring and the stamp written from it still compare equal; anything else differs, so two serves with different provenance give `ambiguous_serves` whatever the order |
| 3 | Reuse improved invalid evidence (a flow weight that failed only on the fresh check; a transient weight or replay failure) | The proof of a canonical scoring is computed **once** from the actual scorer input (`scoring_proof`) and shared by the event and the stamp, so a fresh check and a later reuse cannot disagree. A stamp is written only when the proof is complete (input, output and replay digests, configuration digest, baseline callable, replayable input, weights that reproduce `overall_score_raw` with no weight error); otherwise it is refused (counter `stamp_refused`), and a hit or join of that entry can only be `cached_unstamped`. A fresh event with an incomplete proof carries `proof_incomplete` |
| 4 | A setting changed only while scoring ran was not bound | Every canonical scoring event records the configuration digest **at scoring time** (`configuration_digest()`, a bounded memo keyed by the allowlisted settings and the objects behind the effective readings). An event whose configuration differs from the receipt's gives `configuration_at_scoring_differs` |
| 5 | A7: `ClientDisconnect` from the check escaped; abandoned state stayed populated; late settlement writes landed | `ClientDisconnect`, `ConnectionError` and `OSError` during the check count as a disconnect. Abandonment and the emergency fallback call `Collector.clear()`, which closes the collector and drops events, records, unreplayable inputs, errors, the settlement index, runs, lineage, choices and discarded attempts. A closed collector also refuses `settle_run`, `settle_choice` and `served_fresh` |
| 6 | M1 peak measured from capture through finish (8.76 MB success, 9.5 MB oversize) | Each evidence record is held zlib-compressed (level 1) from the moment it is captured; the 6 MiB evidence budget still counts uncompressed bytes. The evidence block decompresses one record at a time while streaming. The bytes the receipt adds to the served response are taken from the signed receipt's canonical size (ASCII-escaped, so never shorter than FastAPI's UTF-8 rendering) plus the two meta entries, instead of encoding the receipt a second time. Measured with ChatGPT's test (capture through finish): 2.13 MiB, 2.25 MiB (oversize) and 3.02 MiB (oversize), against the 8 MiB limit |
| 7 | CI and test isolation | S6 freezes `_mono` before both writes and asserts that B holds a live stamp of its own (`cached_stamped` alone, `unresolved` with A in the same request). The counters test checks only names new to the run, accepts the `stamp_refused` class and checks name length (at most 80); it passes before and after the review files |

No merge, deployment or activation follows from this revision.


## 10. Revision after ChatGPT's fourth review (HOLD at `fde42287`)

ChatGPT accepted the A7 cleanup, the S6 clock isolation and the M3 upper bound (it matched ASCII HTTP deltas and exceeded the Arabic, CJK and emoji deltas). Its fourth regression file is added unchanged as `tests/test_v6_receipt_review_fde42287.py` (SHA-256 `7aa5ca04…b207`, 37 tests, final newline kept). CI failed at `fde42287` on line 153 of its third file: the literal 67.73 came from an unpinned stack (numpy 2.5.3, pandas 3.0.5), and the pinned CI and production stack (Python 3.11.18, numpy 1.26.4, pandas 2.3.3) gives 67.72. ChatGPT authorized replacing only that assertion with exact equality to an independent, same-runtime enforce control on a separate cold engine with receipts off, asserting that the control differs from the default. The revised file's SHA-256 is `a384628b58653efef21db79ab89680bf5adba7c4092f5c0b071da27e25c559ea`; no other line changed. All four review files pass on both stacks (25 + 21 + 24 + 37).

| # | Finding | Change |
|---|---|---|
| 1 | P1: a receipt failure changed production scoring (an exception in `scoring_proof()` fell into the canonical scorer's handler, so the local fallback published and cached a different score) | Every receipt and provenance call in the scoring hook goes through `_pr_safe` (capture, proof, scoring event, written fields, stamp, settlement choice, fallback events). An instrumentation exception is counted (`instrumentation_error`) and never reaches the scorer's handler. A failed proof becomes a marker that is never complete, so the evidence is refused and nothing is stamped; the successful scoring patch is kept |
| 2 | P1: discarded reads still authenticated unrelated scores (an instrument method that read the cache and then raised, returned empty or triggered a signature retry; an external quote fetch with partial, empty or scoreless rows) | **Route.** Every engine call of the instrument fetch (each method, each signature retry, each per-symbol call) is its own attempt; a call that raises is discarded at once, and a method whose result is not used is discarded. **Engine.** After the external-rows merge, a symbol keeps the attempt's evidence only when the served quote actually supplied the published score (the quote carries a score and the merged row's scored fields equal the quote's); otherwise that symbol's events in the attempt are discarded (`discard_symbol`), so a snapshot score is `unresolved` |
| 3 | P1: an incomplete proof still qualified (missing or empty weights, `reproduces_raw=None`; a failed output-record compression gave an unverified fresh response and a verified cache hit) | `proof_complete` requires computed weights that affirmatively reproduce `overall_score_raw` (`reproduces_raw is True`), keeping the scorer's explicit insufficient-input case (no contributing weights). Both evidence records must have been kept (`records_ok`); a record that is over budget or whose compression failed makes the scoring neither verifiable nor stampable. In the receipt such an event names the unrecorded digest instead of referencing a record that is not there |
| 4 | P1: the settlement pass was missing from evidence identity | The evidence identity of fresh and stamped serves includes the settlement pass and the configuration at the publication decision |
| 5 | P1: configuration binding incomplete (a reading changed without its reader object changing; settlement used observe only during publication) | `configuration_digest()` is computed afresh from the current value of every allowlisted setting and resolved reading (no memo; about 0.26 ms). The settlement choice records the configuration at the publication decision, for the collector and in the stamp; a decision under a configuration other than the receipt's gives `configuration_at_decision_differs`, kept on reuse |
| 6 | P1: M1 peak above 8 MiB (one 3.10 MB or 4.25 MB input record; an Arabic envelope) | Canonical serialization is streamed (`_canonical_iter`): byte for byte the same as `canonical_bytes` (a new randomized test checks this, Arabic, CJK, emoji and lone surrogates included), but a value estimated above 512 KiB is serialized in parts (the estimate is never below half the real length of any text value) (a long string in 32 Ki-character slices, a dict or list member by member), so `digest()` never holds a large response or input whole. The size estimate is shared across one envelope's digests. Build time on the T2 fixture (pinned stack): median about 29 ms, p95 32 to 37 ms, against 24 ms and 30 ms before, and the 60 ms limit. An input record larger than 1 MiB is not kept (`MAX_RECORD_RAW_BYTES`, a new implementation bound below every frozen threshold; its scoring is then neither verifiable nor stampable). The output section keeps one digest per row instead of each row's cell bytes. Measured with ChatGPT's tests on the pinned stack: 2.53 MiB for one 200-byte, 3.10 MB or 4.25 MB input, 2.32 MiB for the ASCII and the Arabic envelope, and 2.53, 3.35 and 4.18 MiB for the third file's capture-through-finish cases, against 8 MiB |
| 7 | CI: the literal at line 153 of the third file | Replaced as authorized (above) |

Also: the pinned stack is now part of local verification (a Python 3.11.18 environment from `requirements.txt`, the CI and production stack). On it, the near-deadline fixture of `tests/test_v6_producer_receipt.py` was at the edge with 0.05 s a provider call: the legacy run alone took about 1.0 s against the 1 s proxy timeout, so either side could time out (it failed at `fde42287` too, before this revision). The "under" case now uses 0.03 s a call (about 0.65 s); the "over" case (1.5 s) is unchanged. `tests/test_route_error_redaction.py` extracts the three new route helpers with the handler it executes.

No merge, deployment or activation follows from this revision.


## 11. Revision after ChatGPT's fifth review (HOLD at `fc907420`)

ChatGPT approved the authorized f3ec0ea7 correction and its revised checksum, and the redaction helper extraction. Its fifth regression file is added unchanged as `tests/test_v6_receipt_review_fc907420.py` (SHA-256 `eae1b97d…5764`, 44 tests, final newline kept). All five review files pass (25 + 21 + 24 + 37 + 44).

| # | Finding | Change |
|---|---|---|
| 1 | P1: other instrumentation sites could still change results (`carry`, `carry_stamp`, `cache_written`, `cache_event`, `served_fresh`, `settle_run`, `set_candidate`, `check_before_compaction`) | Every remaining engine site goes through `_pr_safe` (join and cache-hit events, `flight_result`, `cache_written`, `carry_stamp`, `carry`, `served_fresh`, `settle_run`), and the route guards its own (`set_candidate` and `reset_candidate`, `check_before_compaction`, `mark_emergency_fallback`, `open_session`, `activate`, `abandon`, `deactivate`, `finish`, attempt calls). A failed receipt call costs the receipt (a status, or an unverifiable one), never the rows |
| 2 | P1: discarded attempts still authenticated snapshots (a root proxy signature retry; a per-symbol call that also read another symbol) | `get_sheet_rows` and `get_enriched_quotes` are attempt boundaries for an opted-in request (`_pr_attempt_boundary`): a call that raises (a caller's signature retry included) is discarded. A kept attempt is limited to the symbols its result supplied (`limit_attempt`): each per-symbol call to its own symbol, a batch method to the rows it returned |
| 3 | P1: an instrumentation failure could leave invalid evidence eligible (`begin_attempt`, `discard_symbol`, `_pr_supply_check`, `settle_choice`, `stamp_choice`) | Any instrumentation exception calls `poison()`: the request's collector is marked, so every row is `unresolved` (`instrumentation_error`), and the task's pending stamps are dropped and it binds no more. `stamp_choice` also poisons on its own internal failure |
| 4 | P1: the settlement configuration and proof of contributing passes were not bound (decision switched off; pass 1 or pass 2 switched off; proof failures in pass 1 or 2) | Settlement off now records its pass-1 publication decision with its configuration. For fresh evidence of a settled publication, every contributing pass (pass 1 and the published run's scorings up to the settled pass) must carry the receipt's configuration and a complete proof; shadow runs stay diagnostic. Stamps get the same check from a per-task trajectory (each canonical scoring's configuration and proof, and the run roles), recorded in the stamp as `contributing_pass_unverified` and kept on reuse. A pass that was never recorded in the task does not count: the engine scores and settles a row in one task, and the fourth review's synthetic stamps (a settled choice with no recorded run) still verify as that file requires |
| 5 | P1: the 1 MiB record limit depended on the leader | `capture_for_stamp()` streams the input's digest and refuses a stamp over `MAX_RECORD_RAW_BYTES`, the same limit as a receipt's |
| 6 | P1: M1 with compound inputs (45,000 integers, 50,000 prices, six near-limit records) | A long list is serialized in 1,024-element slices (a slice that fits in one call), a record is assembled in one bounded `bytearray`, and a record is inflated in 64 KiB chunks in the evidence block (the credential check spans chunk boundaries). Once the compressed evidence exceeds what any receipt can carry (`MAX_PACKED_EVIDENCE_BYTES`, three quarters of 512 KiB), the receipt is certain to be oversize: the records held are released and none is kept (not a failure: a stamp is not refused for it, for either leader). Measured on the pinned stack: 3.00, 3.09, 3.75 and 0.87 MiB for the compound cases; 2.32 to 3.35 MiB for every earlier peak case |
| 7 | P2: the near-deadline fixture could pass without its intended branches | It records the proxy outcome and requires the proxy to succeed under the deadline (dispatch `external_proxy`, every row) and to time out over it, then identical decisions on and off; the 1 s deadline is asserted. It uses five symbols: a cold 25-symbol batch alone takes about 0.9 s on the pinned stack, so it could not sit reliably under 1 s at any delay |

No merge, deployment or activation follows from this revision.


## 12. Revision after ChatGPT's sixth review (HOLD at `10a22732`)

ChatGPT accepted the five-symbol deadline branch assertions and asked to keep near-boundary coverage of a warmed 25-symbol batch. It rejected the lenient stamp rule of section 11 and authorized amending only the setup inside `test_duplicate_settlement_pass_is_not_chosen_by_read_order` of `tests/test_v6_receipt_review_fde42287.py`, which now records a real pass 1 and published run before `stamp_choice`. That replacement is applied exactly as given and nothing else in the file changed; its SHA-256 is now `4dbb92b681be54992bfa32351cb2943f3bb7c2350da4bc9ffc4d465f32e48c0f`. Its sixth regression file is added unchanged as `tests/test_v6_receipt_review_10a22732.py` (SHA-256 `883735a9…1a22`, 51 tests, final newline kept). All six review files pass.

| # | Finding | Change |
|---|---|---|
| 1 | P1: production behaviour changed with both flags off (the variadic async decorator deferred argument-binding errors to await time, where the route's `_maybe_await` swallowed them, skipping a signature retry) | The decorator is removed. `get_enriched_quotes(self, symbols, page="")` and `get_sheet_rows(self, sheet, *, limit, offset, body, **kwargs)` keep their explicit signatures, so binding errors raise at call time as before; without a collector each awaits its original body (`_get_enriched_quotes_body`, `_get_sheet_rows_body`), and with one it awaits the same body as one attempt (`_pr_attempt_call`) |
| 2 | P1: attempt attribution too broad (a conflicting `ticker` or `requested_symbol`; an older row followed by a fresh duplicate in one batch) | A kept attempt supplies a symbol only unambiguously: its row's `symbol`, `requested_symbol` and `ticker`, where present, must all name exactly that symbol, and the symbol must occur once in the raw result. A conflicting alias or a duplicate supplies nothing, so that row cannot verify |
| 3 | P1: a missing settlement pass must invalidate a stamp | Strict: a stamp's choice verifies only with pass 1 recorded, no settlement scoring outside a run, and, for a settled publication, the published run with every pass up to the settled one; otherwise `contributing_pass_unverified` |
| 4 | P1: publication trajectory and duplicate ordering (observe: a published run with a temporarily higher pass limit decided that pass 1 is published; two fresh serves with identical final passes but different earlier configuration verified in one order only) | For a pass-1 publication after a published run, that run's scorings contribute too (its stability decided the publication); shadow runs stay diagnostic. The identity of a fresh serve and of a stamp includes a digest of its contributing passes (configuration and proof completeness, `contributing_sha256` in the stamp), so serves with different trajectories never collapse, in either order |
| 5 | P1: emergency fallback and collector cleanup (a failed `mark_emergency_fallback` let an ok receipt out; a failed `abandon` left events in an open collector; failed activation or deactivation left a collector bound) | The route enforces A1 and A7 directly after the hooks (`_receipt_withdraw`): the session is no longer ready (an emergency fallback keeps only its status) and the collector is closed and emptied. A failed activation unbinds the collector and serves the legacy response with a status; a failed deactivation unbinds it and poisons the request, so nothing verifies |
| 6 | P1: the record limit was not enforced after oversize | `capture()` refuses any record over `MAX_RECORD_RAW_BYTES` whatever the evidence state, so eligibility no longer depends on order |
| 7 | P1: M1 with nested inputs (45,000 `{"close": i}` records; `encode_value()` materialized the copy) | Capture streams the encoded form (`_encoded_iter`): a value estimated small is encoded in one call, a large dict, list or tuple member by member (lists in slices), byte for byte the same as `canonical_bytes(encode_value(value))`, with the same unreplayable verdict. `capture()` no longer returns the encoded copy (nothing used it). Capture peak with ChatGPT's fixture on the pinned stack: 1.46 MiB for 45,000 nested records (it reported 9.64 MiB), 0.40 MiB for 500 |

Also: a warmed 25-symbol batch whose proxy answers 0.95 s and 1.05 s after the call, against the 1 s deadline, is covered (`test_fixture_warm_batch_at_the_deadline_is_identical_on_and_off`: the same branch, dispatch, publication and scores on and off). On accounting, as ChatGPT noted: the sum of individually compressed records does not prove that one combined stream could not fit. `MAX_PACKED_EVIDENCE_BYTES` is a conservative capacity rejection. A request near that limit can be reported oversize even when a combined stream might have fitted.

No merge, deployment or activation follows from this revision.


## 13. Revision after ChatGPT's seventh review (HOLD at `131fcebb`)

ChatGPT accepted the explicit method signatures, the record-limit correction and the warmed deadline coverage, and confirmed both revised checksums. Its seventh regression file is added unchanged as `tests/test_v6_receipt_review_131fcebb.py` (SHA-256 `ef4d381f…600d`, 56 tests, final newline kept). All seven review files pass.

| # | Finding | Change |
|---|---|---|
| 1 | P1: `_receipt_symbol_forms()` ran with both flags off, and a failure in it changed a scored response | The symbol forms are computed inside `_receipt_supplied` only when a collector is present and the call has attempts to limit; a failure there poisons the evidence and returns. With both flags off nothing of it runs |
| 2 | P1: discarded duplicates still authenticated another row (a `Symbol` spelling, a read-only mapping, case-equivalent keys; the external-rows merge keeping the last duplicate; the route's global de-duplication keeping another provider's row) | Aliases are read under any spelling of symbol, requested_symbol or ticker from any mapping type; keys are compared case-insensitively; a symbol named by more than one row or key supplies nothing. The engine merge counts the quotes per symbol and discards a duplicated symbol's evidence (`_pr_quote_duplicates`). Before either global de-duplication the route records any symbol several candidate rows name (`mark_ambiguous`), and the receipt also treats a symbol published twice as ambiguous: such a row is `unresolved` (`ambiguous_publication`) |
| 3 | P1: settlement settings actually consumed were not bound (mode, page scope, pass limit changed and restored around consumption) | `_f7_settle_pass` records the parameters it consumed (mode, the page-scope decision with its page, the pass limit `_f7_settle_result` read, passes run, status, the unresolved mode) and passes them with every publication choice, to the collector and to the stamp. The receipt compares them with what its configuration implies now (`settlement_parameters_differ`), and they are part of the evidence identity. The pass limit is read where it is consumed (a context variable set inside `_f7_settle_result`; no business value changes) |
| 4 | P1: incomplete observe trajectories remained eligible | The published run must hold exactly the scorings the settlement reports it ran (`passes_run`), on the fresh side and in the stamp trajectory, including when pass 1 is published; shadow runs stay diagnostic |
| 5 | P1: distinct trajectories collapsed (different first passes converging to identical final digests) | `contributing_digest` binds each contributing pass's configuration, proof completeness, input digest and replay-output digest |
| 6 | P1: A7 cleanup incomplete after a failed hook | `_receipt_withdraw` also empties `attempt_symbols`, `discarded`, `discarded_symbols`, `failed_records` and `ambiguous`, and zeroes the evidence counters, each independently |
| 7 | P1: M1 with 140,000 empty mappings and a 3.6 MB binary value | The size estimate counts what an encoded copy allocates (each container's header and slots; binary data as base64 text), so such inputs are encoded in slices; a large `bytes` value is streamed as base64 in 48 KiB slices, byte for byte the same as `encode_value`. Capture peaks with ChatGPT's fixtures on the pinned stack: 1.09 MiB for 140,000 empty mappings (both paths), 1.22 MiB (receipt) and 0.16 MiB (stamp only) for the 3.6 MB binary value |

No merge, deployment or activation follows from this revision.

## 14. Revision after ChatGPT's eighth review (HOLD at `ec1912db`)

ChatGPT accepted the binding of contributing trajectories to their input and output digests, and the cleanup in `_receipt_withdraw`. Its eighth regression file is added unchanged as `tests/test_v6_receipt_review_ec1912db.py` (SHA-256 `789e9cdd…c02e`, 58 tests, final newline kept). All eight review files pass.

| # | Finding | Change |
|---|---|---|
| 1 | P1: two new observation sites could change production results. The consumed-limit context variable was read and set with both flags off, and an injected failure blanked a score. A failure in `_receipt_mark_duplicates` sent the route to its emergency fallback | The engine touches the consumed-limit variable only when it is observing (an opted-in collector or `TFB_PRODUCER_PROVENANCE`), and only through `_pr_safe` (`_pr_note_max_passes` / `_pr_read_max_passes`). A failure poisons the evidence and the score is unchanged. In the routes, every ambiguity mark first checks for an opted-in collector and then runs through `_receipt_guard`, so a failure invalidates the receipt and never the rows |
| 2 | P1: duplicate evidence survived earlier reductions. Map keys that name the same symbol in direct and nested maps (the route looks rows up by key) were not caught. Conflicting proxy aliases were removed by the schema projection before the check ran. The `routes/advanced_analysis.py` path sliced away a duplicate before the check ran | `producer_receipt` now owns the rule (`row_symbols`, `ambiguous_symbols`, `ambiguous_keyed`). A symbol is ambiguous when two entries name it, and every symbol of an entry that names more than one is ambiguous. An entry of a keyed result names its key and its row's aliases. It is applied at four points, each before any lookup, projection, slice or de-duplication can discard which row named what: (a) on every instrument-fetch result, keyed and raw (`_receipt_supplied`); (b) on proxy rows as received in `_normalize_external_payload`, before projection; (c) before the global de-duplication; (d) in `routes/advanced_analysis.py` `_normalize_external_payload`, before its projection and slice. Such rows are `unresolved` (`ambiguous_publication`). `routes/advanced_analysis.py` keeps version 4.20.0, as `routes/analysis_sheet_rows.py` keeps 4.9.0: no business behaviour changes, and nothing runs unless the request opted in |
| 3 | P1: the pass-1 settlement mode read for confidence provenance was unbound. Changing it at that read and restoring it immediately afterwards changed the control score, and the result still verified | `_compute_scores_canonical_first` makes the same reads in the same order, but keeps the mode it consumed (`_conf_mode`, pass 1 only). The proof records it (`consumed`) and checks it against the engine's configuration at proof time (`consumed_ok`). A mismatch makes the proof incomplete: the fresh evidence is `proof_incomplete`, no stamp is written, and the trajectory's pass 1 is incomplete. A change that lasts through the proof is caught by the configuration digest, as before |
| 4 | P1: with unresolved publication enabled, suppressing `Collector.settle_choice` or `stamp_choice` made the evidence verifiable | The pipeline's pass-1 scoring runs with `_PR_PIPELINE_SCORING` set (observers only, through `_pr_safe`). Its proof, event and stamp carry `choice_required`. Evidence that carries `choice_required`, or that comes from a settlement iterate, with no recorded publication choice is `publication_choice_missing`, fresh and cached alike. Direct scorer calls outside the pipeline (the synthetic fixtures) carry no requirement and behave as before |
| 5 | P1: the streamed binary branch ignored the depth limit | The streaming branch applies only below `MAX_ENCODE_DEPTH`. At the limit the reference encoder's rule applies (`{"$unrepresentable":"depth"}`) |
| 6 | P1: M1 was above the frozen peak for a set of 160,000 integers (9.21 MiB) and a mapping of 180,000 entries (11.00 MiB) | The size estimate counts a set's member list and sort keys. A large set is encoded from runs sorted by canonical member bytes (a run's sort keys are capped at 256 KiB) and merged lazily with a stable merge, so ties keep iteration order exactly as `encode_value`'s stable sort does. A large mapping is encoded in sorted key slices; the sorted key list is its only copy, and keys that are not strings follow `encode_value`'s naming and last-write rule. A mapping with more than `MAX_KEY_CONVERSIONS` (4,096) keys that are not strings is written as `{"$unrepresentable":"keys"}` by both encoders. The bytes are identical to `canonical_bytes(encode_value(value))` on every probe, including mixed and nested sets, key collisions and binary data at every depth. Capture peaks with ChatGPT's inputs on the pinned stack: set 3.77 MiB (receipt) and 3.25 MiB (stamp only); mapping 2.63 MiB and 1.99 MiB |

No merge, deployment or activation follows from this revision.

## 15. Revision after ChatGPT's ninth review (HOLD at `ee0e722d`)

ChatGPT closed round-8 findings 1 (isolation), 4 (required publication choice) and 5 (binary depth), confirmed CI fully green at `ee0e722d` (M1 and the pinned whole suite included), and reported that all 14 of its extra encoder-equivalence probes passed. Its ninth regression file is added unchanged as `tests/test_v6_receipt_review_ee0e722d.py` (SHA-256 `ab9b26ef…9625`, 60 tests, final newline kept). All nine review files pass.

| # | Finding | Change |
|---|---|---|
| 1 | P1: serving lineage incomplete. A row from another engine, with the same score and price but different inputs, was authenticated by a fresh or cached read the consumer never used | Supply is now bound to content. The collector keeps a shallow copy of every row the engine served (fresh, cache hit, join) and of rows derived only from checked rows: the engine's `get_sheet_rows` output, and `routes/advanced_analysis.py`'s published envelope. Where a consumer receives rows from a source that can substitute them, every row must carry a held row's content. The receive points are: the engine's external-rows merge and engine-only path (quotes from `get_enriched_quotes`), `routes/advanced_analysis.py` before projection, the analysis route before projection, and every instrument-fetch result. "Carry" means every field the row has equals the held row's value; timestamps are exempt, and a field the held row lacks must be empty. Otherwise the symbol is unsupplied and its row is `unresolved` (`row_not_supplied`). Copies are bounded: at most 16 per symbol and 4,096 per request, never serialized, and cleared by `clear()` and `_receipt_withdraw` |
| 2 | P1: `_pr_quote_duplicates` missed conflicting aliases within one quote | It applies the shared rule (`ambiguous_symbols`) as well as its normalized-duplicate count, so a quote that names several symbols discards its evidence for each |
| 3 | P1: `_extract_rows_like` drops a symbol map's keys before any check | Before extraction, `ambiguous_maps` reads every symbol map in the payload, using the extractor's own predicates (`_is_meta_wrapper_key`, `_looks_like_symbol_token`). A symbol map is a mapping whose non-meta keys all look like symbols and whose values are all mappings; numeric index maps are excluded. Each entry names its key and its row's symbols. Mismatched or swapped keys are therefore ambiguous, and their rows are also unsupplied |
| 4 | P1: identity missed aliases the projections accept, and nested quote or snapshot objects | `row_symbols` reads every field whose name, lower-cased and reduced to letters and digits, is `symbol`, `requestedsymbol`, `ticker`, `code`, `instrument`, `security`, `symbolcode` or `symbolnormalized`. It also reads the nested mappings the projections read fields from, three levels deep. The complete identity is checked before projection and again before the de-duplication and slice, in both routes |
| 5 | P1: `scoring_proof` read the consumed-mode comparison and the configuration digest separately | The proof reads the configuration once (`configuration_manifest()`). It compares each consumed setting with that manifest's own reading (`engine.settle_mode`) and records that manifest's digest. The build does the same: `_settle_params_expected` takes the readings of the receipt's own manifest (mode, pass limit, unresolved mode, and page scope from the configured pages), so the comparison and the configuration digest come from one read |
| 6 | P1: M1 above 8 MiB for large set members (14.89 MiB), merged sort runs (9.73 MiB) and escaped mapping keys (9.16 MiB) | Both encoders now share three set rules, applied before any sort key is built. A set with a member estimated over `MAX_SET_MEMBER_BYTES` (256 KiB) is `{"$unrepresentable":"set_member"}`. A set whose members' canonical bytes total more than `MAX_RECORD_RAW_BYTES` is `{"$unrepresentable":"set_size"}`; the streamed encoder stops building runs as soon as the total passes it, so the merge never holds more than that in keys. Mapping keys are counted by their escaped cost and streamed in slices like any text. Bytes stay identical to `encode_value` on every probe. Capture peaks with ChatGPT's inputs on the pinned stack: mapping key 1.51 / 0.57 MiB (receipt / stamp only), merge 0.37 / 0.00, binary 1.22 / 0.16, set member 0.37 / 0.00, small 0.41 / 0.14 |

The identity and map scans were made cheaper so that the opt-in overhead stays small: a type fast path for scalars, a cached field-name test, and one scan per reduction point. On the paired T2 run the mean added time is about 33 ms. `routes/advanced_analysis.py` keeps version 4.20.0. No merge, deployment or activation follows from this revision.

## 16. Revision after ChatGPT's tenth review (HOLD at `9ba8cdbd`)

ChatGPT accepted the external-merge ambiguity, proxy-map extraction, projection-alias and settlement-mode corrections. All 20 of its extra encoder and boundary probes passed, and CI was fully green at `9ba8cdbd`. Its tenth regression file is added unchanged as `tests/test_v6_receipt_review_9ba8cdbd.py` (SHA-256 `177bf70a…1c60`, 68 tests, final newline kept). All ten review files pass. ChatGPT asked for findings 1 to 4 to be solved by one publication-lineage mechanism; that mechanism replaces the pooled supply copies of round 9.

### Publication lineage (findings 1 to 4)

- **Roots.** Every row the engine serves (fresh, cache hit or join) is held with the seq of its own serve event (`note_served`).
- **Derived rows.** A derived row is held with the lineage of the checked rows it was built from, and is not held at all when none was checked (`note_derived`).
  - The engine's `get_sheet_rows` runs inside a derive scope (`_pr_attempt_call(..., derive=True)`, `derive_begin` / `derive_end`). The quote checks inside it (external-rows merge and engine-only path) record lineage by symbol, and each returned row takes the lineage of its symbol's checked quote. A historical score kept after a failed refresh has no checked quote, so it certifies nothing.
  - `routes/advanced_analysis.py` keeps the lineage of the rows it checked before projection, and holds its published envelope with it.
- **Checks.** Every receive point binds rows to held rows (`check_supplied`, `check_keyed`):
  - A row must equal a held row of its symbol in every field. Equality is symmetric (timestamps are exempt, and a missing field equals an empty one), so a reduced row is not a held row.
  - A row naming several symbols is marked ambiguous at the check itself, including on the engine-only path.
  - A row that matches no held row is unsupplied.
  - A keyed result is bound by key and row together: a row whose identity is only its key is bound by that key, and a model object is bound by its own dump.
- **Publication.** The route's own checks are final: the analysis route's external payload before projection, and the instrument fetch result. Their lineage becomes the publication's (`published_lineage`).
- **Build.** A published row verifies only if its lineage names a serve of its symbol that is admissible: the same candidate and attempt filters as scoring events. Otherwise it is `unresolved` (`row_not_supplied`).

Held copies are bounded (16 per symbol, 4,096 per request), never serialized, and cleared by `clear()` and `_receipt_withdraw`.

### Findings 5 and 6

- **Configuration across the scorer (finding 5).** The engine reads the configuration digest right before the scorer runs (`config_before`). The proof records the manifest read after it; if the two differ, a setting changed while the scorer ran and the proof is incomplete (`config_changed`). The proof is also incomplete when any resolved reading of that manifest failed (`config_unreadable`). At build time, a receipt whose own manifest has a failed reading verifies no row (`configuration_unreadable`).
- **Memory while recording supply (finding 6).** `_is_symbol_field` rejects names longer than 64 characters without normalizing or caching them, and `_symbol_text` reads at most 128 characters of a symbol value; any other value counts as its type name. Recording a serve whose row carries the 800,000-character Arabic key now peaks at 0.005 MiB (fresh) and 0.002 MiB (cache hit).

No merge, deployment or activation follows from this revision.

## 17. Revision after ChatGPT's eleventh review (HOLD at `84cc2edf`)

ChatGPT confirmed CI fully green at `84cc2edf` (T2, M1 and the pinned whole suite) and reported 816 existing checks passing on its side. Its eleventh regression file is added unchanged as `tests/test_v6_receipt_review_84cc2edf.py` (SHA-256 `242bbad7…f411`, 94 tests, final newline kept). All eleven review files pass.

| # | Finding | Change |
|---|---|---|
| 1 | P1: opting in changed production output. `check_keyed()` called `model_dump()` before the route did, so a single-use model published a blank score | The instrumentation never converts a received object. The instrument path's final binding moved to the route's own conversion loop: `bind_published(key, source, row)` receives the object and the mapping `_to_plain_dict` already made of it. It binds by the source object when that object is held with this content, and otherwise by the converted row's content. `model_dump` runs exactly once, in production code. `_receipt_supplied` keeps attempt limiting and ambiguity only |
| 2 | P1: equal-content rows borrowed provenance. `_bind` unioned matching serves, so an unstamped row from a rejected proxy, failed or empty method verified through another entry's stamp, even with identical timestamps | Lineage now follows the returned object. A held row is kept by the object itself, alive for the request; the engine's batch copy (`dict(r)` in `_get_enriched_quotes_body`) carries it (`carry_held`), and so does get_sheet_rows' derive scope. A received object that is held yields exactly its own lineage. Content matching is the fallback only for a copy no production step made, and only among rows held for the same candidate. At build, a row verifies only if its lineage is non-empty and every serve it names is admissible; a row that may have come from a rejected or discarded read is uncertain (`row_not_supplied`) |
| 3 | P1: discarded refreshes certified historical rows (a skipped `MappingProxyType` quote, a duplicate refresh) when an unrelated live read came first | The derive scope takes lineage only from the quote that survived the merge and `_pr_supply_check`, which now returns whether it kept the quote (`derive_add(sym, lineage_of(quote))`), and from engine-only rows as used. `check_supplied` no longer writes to the scope |
| 4 | P1: held content was mutable and type-insensitive (an in-place nested change still verified; `True` matched `1.0`) | Each held row keeps a content digest taken when it is held: canonical and type-preserving, every nested value by value, timestamps aside, streamed when large (`row_content_digest`). A held object whose current digest differs has no lineage; a copy binds only by exact digest |
| 5 | P1: a setting changed only during the scorer's own read; both surrounding manifests agreed | `env_generation()` counts environment changes process-wide through audit events (`os.putenv`, `os.unsetenv`). The hook is added on first use, only when observing. The engine reads the count with the pre-scorer configuration digest; any change while the scorer ran sets `config_changed`, even one restored before the second read |
| 6 | P1: a configuration observation error failed open (`config_error` was ignored) | `proof_complete` rejects `config_error`. A failed pre-scorer digest passes `"unavailable"`, which never equals a manifest digest, and an exception in an observer poisons the evidence through `_pr_safe` |
| 7 | P2: symbol length limits hid a second identity (a 65-character alias name, 128 leading spaces) | Long field names are scanned without copying, stopping once they hold more letters and digits than any alias, so padding cannot hide one. Symbol values are stripped whole up to 1,024 characters. A longer value, or a non-text value, is named by an `<UNCHECKED:…>` marker: it can never supply a symbol's lineage, and next to any other name it makes the row ambiguous |

The content digest uses one-shot encoding when the row fits, and engine copies reuse the held digest, which keeps the opt-in overhead near 45 ms per 25-row request in this sandbox. No merge, deployment or activation follows from this revision.

## 18. Revision after ChatGPT's twelfth review (HOLD at `9d7b7178`)

ChatGPT's twelfth regression file is added unchanged as `tests/test_v6_receipt_review_9d7b7178.py` (SHA-256 `7e357957…d035`, 87 tests, final newline kept). All twelve review files pass.

| # | Finding | Change |
|---|---|---|
| 1 | The instrument loop read `data_map.get(sym)` twice: once for the row and once for the receipt binding. A mapping that answers differently, or only once, made the receipt bind a row other than the published one | One lookup. The route keeps the object it received (`_rc_src`), converts it once, and passes both to `bind_published` |
| 2 | The proxy binding paired extracted rows with payload rows by its own guess, not by the branch `_extract_rows_like` took (camel-case keys, a page key, nested `data.rows`, `recommendations`, a second list beside the first) | `_receipt_row_sources` follows `_extract_rows_like`'s branches in the same order, without converting anything, and returns the source object of each extracted row (or nothing where it cannot know). `bind_rows` binds each published row by its source object when the source still holds this content, and otherwise by the row's own content. A shape the twin cannot follow, or a count that does not match, binds every row by content |
| 3 | The content fallback lent provenance: a copy of a row from a rejected read matched an admissible row of the same content held for another candidate; and the per-content history kept only 16 entries, so the 17th and later holds dropped silently | The fallback returns the union of every row held with this content, whatever its candidate, and the build requires every serve named to be admissible, so content that could have come from a rejected or discarded read fails closed. Past either bound (16 entries for one content, 4,096 rows in all) provenance is marked truncated, and every content match then returns a denied lineage that is never admissible |
| 4 | A row a failed, empty or skipped derivation produced inherited the evidence of an earlier derivation of the same symbol | `note_derived` holds a row whose symbol has no accepted lineage as denied: neither the row nor a copy of its content can supply the symbol |
| 5 | The cached-score comparison was type-insensitive: a score changed to `True` or to its own text still matched the cache stamp | `_typed_equal`: a boolean equals only a boolean, a number equals only a number (by value), text equals only text. It decides both identity and scored-field equality |
| 6 | `sys.addaudithook` can be declined by a runtime audit policy without raising, so the environment counter could read zero changes when it saw none | Every read of `env_generation()` raises a private probe event and requires the hook to have seen it. Without that acknowledgement the counter is unavailable (`None`), the engine passes `-1`, and the scoring proof records `config_changed` |
| 7 | M1: `row_content_digest` built a copy of the row to drop timestamps, which doubled peak memory on a 180,000-key row | The digest reads the row through `_ContentView`, a read-only view without the two timestamp fields; it encodes one shot when the row fits and streams otherwise. Peak memory at serve stays under 8 MiB for that row |

The withdraw helper also empties the new truncation state. No merge, deployment or activation follows from this revision.

## 19. Revision after ChatGPT's thirteenth review (HOLD at `686f603b`)

The earlier review conversation stopped displaying replies (a content notice replaced them), so this review ran in a new conversation in the same ChatGPT project. ChatGPT confirmed CI green at `686f603b` (878 passed in the receipt step, the 300-request M1 test passed). Its thirteenth regression file is added unchanged as `tests/test_v6_receipt_review_686f603b.py` (SHA-256 `6e573661…21f3`, 32 tests, final newline kept). All thirteen review files pass.

| # | Finding | Change |
|---|---|---|
| 1 | P1: wrong cache generation reported. Two stamped reads with equal evidence but different generations reported the first, even when the second supplied the published row | `_classify` receives the publication's lineage and reports the serve the published row came from. A fresh scoring and a hit of the generation it wrote are one origin; a lineage naming serves of different generations or scorings is `ambiguous_serves` |
| 2 | P1: proxy source substitution. The receipt read the payload a second time (a changing payload gave it another row), and a symbol inserted from a map key made the row bind by content | The extraction records, during its one read, the object each returned row was made from (`_RC_EXTRACT_SOURCES`, set only for opted-in requests; the last step that returns rows names their sources). The second traversal (`_receipt_row_sources`) is removed. `bind_rows` binds each row by its recorded source object, whatever the extraction added; a row without a source (synthesized from a symbol, or from a matrix) by its own content |
| 3 | P1: shared object attribution. One dict reused across a rejected unstamped read and a stamped winning read took only the later origin; past 4,096 holds a later denial was not recorded | A second hold of the same object adds to its lineage, so it keeps every read it came from and a denial is never lost. That update is recorded even past the bound; past the bound, content matching stays denied |
| 4 | P1: missing published price accepted. A recorded price still verified after the published price became empty or was removed | `_same_identity` compares in both directions: a field on one side only is a difference, and values compare by type and exact value |
| 5 | P1: incomplete nested content. A change past the encoding depth stayed verifiable in both encoding paths | `row_content_digest` gives a row the encoding cannot represent completely (depth, size, key type, unknown type, refused set) a digest that equals no other, not even its own next one: the row can never be matched, by object or by content |
| 6 | P2: `_typed_equal` rounded integers above 2**53 | Numbers compare exactly (`a == b` after booleans are handled) |
| 7 | P2: the cache write bound a stamp by plain equality (`1.0` matched `True`) | `cache_written` uses the typed comparison (`_typed_mapping_equal`) |
| 8 | P2: M1 stress. A one-million-key row took 8.82 MiB for its sorted name list | A mapping past `MAX_STREAMED_KEYS` (262,144 entries) is written as `{"$unrepresentable": "size"}` in both encoding paths and recorded as an issue, so its name list is never built and such a row never verifies |

The instrument path keeps its earlier rule (bound by the source object only when the converted row has the source's content), which an earlier review's regression cases require. No merge, deployment or activation follows from this revision.

## 20. Revision after ChatGPT's fourteenth review (HOLD at `abbcf323`)

ChatGPT confirmed five of the eight round-14 findings resolved and three partly resolved. Its fourteenth regression file is added unchanged as `tests/test_v6_receipt_review_abbcf323.py` (SHA-256 `a2f1de3e…413d`, 32 tests, final newline kept). All fourteen review files pass. The local 300-request M1 test passed at `abbcf323`.

| # | Finding | Change |
|---|---|---|
| 1 | P1: converted proxy content received the source's provenance. A dict subclass whose lookups return live values while `dict(source)` held older ones verified | `bind_rows` binds a row by its recorded source only when the extracted row has exactly the source's content read through the source's own lookups, the one recorded transformation aside: a `symbol` inserted when the source has none (`_extracted_from`). A row that differs from its source in anything else supplies nothing |
| 2 | P1: opting in changed published rows. The opted-in path materialized `list(payload)` before converting, so an iterator that reuses one mutable dict gave different rows | The opted-in path converts each row as it is yielded, in the same single pass as the default path, and records its source in that pass |
| 3 | P1: legitimate winning cache reads inherited a rejected read's lineage. The engine's own batch copy took the union of every read of a shared cached object | `_get_enriched_quotes_body` takes the collector's event mark before its reads (`seq_mark`), and `carry_held(old, new, since)` gives the copy only the serves of that object recorded during the call. The shared object itself keeps the union, so publishing it, or a copy no production step made, stays conservative |
| 4 | P1: a failure in source recording changed dispatch to the emergency fallback | Recording goes through `_rc_record`, which never lets an exception reach the extraction: a failure marks the recording failed, `_receipt_check_supply` then raises inside `_receipt_guard`, and the receipt is poisoned while the response is unchanged. Setting and resetting the recording context also go through `_receipt_guard` |
| 5 | P2: repeated same-generation copies kept growing lineage sets (13.62 MiB at 750) | A held row naming more than `MAX_LINEAGE_SERVES` (64) serves is denied, and the denial stays; engine copies carry only their own call's serves |
| 6 | P2: encoding memory. `_fits` visited a container's members before checking its own size; every diagnostic path was retained | `_fits` returns as soon as a container's own size passes the limit, before visiting its members, and counts each pending member's slot. Encoding keeps at most `MAX_ISSUES_KEPT` (32) diagnostic paths and counts the rest (`_Issues`) |

No merge, deployment or activation follows from this revision.

## 21. Revision after ChatGPT's fifteenth review (HOLD at `f0c8d60e`)

Its fifteenth regression file is added unchanged as `tests/test_v6_receipt_review_f0c8d60e.py` (SHA-256 `6ec07864…a756`, 45 tests, final newline kept). All fifteen review files pass. The local 300-request M1 test passed at `f0c8d60e`.

| # | Finding | Change |
|---|---|---|
| 1 | P1: the source changed between comparison and attribution. `_extracted_from` read the source for the comparison and `lineage_of` read it again | `_extracted_from` returns the source digest it compared, and the binding attributes with that digest (`lineage_of(..., digest_now)`, `_bind` entries carry it): the source is read once. `bind_published` does the same for the instrument path |
| 2 | P1: a receipt-only traversal changed published rows. The symbol-map ambiguity scan iterated the payload's lists before the extraction | The ambiguity of the symbol map the extraction reads is decided inside that pass, from its keys and the rows it made (`_rc_record(..., keyed)`); the pre-extraction scan is no longer called. The receipt never iterates the payload |
| 3 | P1: concurrent batches shared attribution through one sequence mark | Each `_get_enriched_quotes_body` call opens its own serve call (`serve_call_begin`; its child tasks inherit it). Serves are kept with the call that made them, and `carry_held(old, new, call)` gives the copy only that call's serves of the object |
| 4 | P1: the lineage cap periodically lost the current serve | A served object's latest `MAX_RECENT_SERVES` (8) serves are kept with their call, apart from its capped lineage, so the copy always gets its own serve |
| 5 | P1: typed values and ordinary mappings were conflated (`{"$decimal": "1"}` encoded like `Decimal("1")`) | A text key starting with `$` is recorded as an encoding issue in both encoding paths, so such a row can never be matched and its record is not replayable |
| 6 | P2: an unguarded read of the recording context | `_rc_active` and `_rc_failed` never raise: a failure poisons the receipt and the extraction takes the default path |
| 7 | P2: two further M1 shapes | `_fits` adds each key's own cost, text or converted, with an early exit. The name lists of nested streamed mappings share one `MAX_STREAMED_KEYS` budget; a nested mapping that would pass it is written as the size marker |
| Obs. | Projection reads aliases in iteration order while content matching ignored order | `row_content_digest` adds a streamed fingerprint of every mapping's key order, so two rows equal in content and different in order never match |

No merge, deployment or activation follows from this revision.

## 22. Revision after ChatGPT's sixteenth review (HOLD at `ff380bbd`)

Its sixteenth regression file is added unchanged as `tests/test_v6_receipt_review_ff380bbd.py` (SHA-256 `478fc18f…0697`, 50 tests, final newline kept). All sixteen review files pass. The local 300-request M1 test passed at `ff380bbd`.

This revision adds one structural rule that closes a whole class of findings: **the receipt reads only the built-in containers themselves** (exactly `dict`, `list`, `tuple`, `set`, `frozenset`). A container of any other type (a subclass, a proxy, a view) is never iterated, converted or looked into by the receipt. In an encoding it is `{"$unrepresentable": type}` with an issue, so a row holding one never matches. A row of another type gets a digest that never matches. Its symbol scan names it `<UNCHECKED:…>`. As a source, its row is bound by the plain row the extraction made, which is what is published. So production reads such an object exactly as often with receipts on as with receipts off, and nothing it answers differently can be attributed.

| # | Finding | Change |
|---|---|---|
| 1 | P1: a rejected copy reordered to match the live row verified | The content index is keyed by content without order, and each entry keeps its key order. A copy matches only if a row with the same content in the same order was held. Its lineage is the union of every row held with that content in any order, so the rejected read is always named |
| 2 | P1: symbol insertion compared a second source snapshot | The one recorded transformation is allowed only for a plain dict source with no `symbol` field at all. The extracted row without that field is compared with the same single source digest. For a source of any other type whose symbol the extraction inserted, the route records `UNREADABLE_SOURCE`, and the row supplies nothing |
| 3 | P1: a concurrent read replaced the winning serve's content snapshot | Each serve inside an engine call is kept with that call and the content digest it saw. `carry_held` gives the copy the call's serves only while the object still has that content; otherwise the copy is denied |
| 4 | P1: eight recent serves could not cover all active calls | Serve records are kept per call until the call's assembly is over (`call_done`), with no fixed window |
| 5 | P1: a nested mapping's `items()` differed from its conversion | Covered by the structural rule: a nested mapping of another type is never read, and its row never matches |
| 6 | P1: receipt processing consumed a nested custom list | Covered by the structural rule: the receipt never iterates it, so the published value is the same with receipts on and off |
| 7 | P2: recording initialization was unguarded | `_rc_new_recording` runs through `_receipt_guard`; on failure the recording is marked failed and the response is unchanged |
| 8 | P2: the order fingerprint copied a long key | Keys enter the order digest as their length, then their text in bounded slices |
| 9 | P2: encoding parity broke under the nested key budget | `encode_value` applies the same shared `MAX_STREAMED_KEYS` budget as the streamed path (one thread-local count), so bytes and issues are identical |

No merge, deployment or activation follows from this revision.

## 23. Revision after ChatGPT's seventeenth review (HOLD at `59d23cdd`)

Its seventeenth regression file is added unchanged as `tests/test_v6_receipt_review_59d23cdd.py` (SHA-256 `84d57e7a…b5c6`, 60 tests, final newline kept). All seventeen review files pass. The local 300-request M1 test passed at `59d23cdd`.

The structural rule now holds at every receipt observation boundary. A container of another type is either never read, or, for a subclass of `list`, `tuple` or `dict`, read only through the built-in type's own methods (`list.__iter__`, `dict.items`, `dict.get`), so none of its overrides ever runs. Production therefore reads it exactly as often, and through the same code, with receipts on as with receipts off.

| # | Finding | Change |
|---|---|---|
| 1 | P1: a rejected unreadable row (an `OrderedDict`, or a row holding a list subclass) let untracked copies borrow the winning stamp | A serve of a row of another type is recorded without reading it (`_unreadable_serve`: no symbol, no fields, the stamp of its cache generation). A held row whose content cannot be indexed (incomplete digest) does the same. Either sets `unreadable_served`, and from then on no untracked copy can verify by content in that request. Rows traced to their own serves still verify |
| 2 | P1: duplicate instrument rows escaped ambiguity detection when the second was unreadable | `_ambiguous`: an entry naming an `<UNCHECKED…>` marker makes every name of that result ambiguous, so an unreadable row never clears an ambiguity |
| 3 | P1: receipt-only reads changed published values (instrument lists and maps, the engine's quote list, a cached dict subclass) | `_receipt_symbol_forms`, `ambiguous_keyed`, `ambiguous_symbols`, `_rows_of` and `_pr_quote_duplicates` read subclasses only through the built-in methods and raise `ReceiptUnreadable` (the guard poisons the evidence) for any other container. `cache_event`, `served_fresh`, `scored_fields`, `identity_fields`, `_row_symbol` and `_plain` never read a row or value of another type |
| 4 | P1: set and frozenset, bytes and bytearray, and set order shared one content digest though they publish differently | The structure digest (formerly the key-order digest) also records whether a set is a set or a frozenset with its members in iteration order, and whether binary data is bytes or bytearray. Equal published forms still match |
| 5 | P2: a cancelled batch kept its serve records | `_get_enriched_quotes_body` calls `call_done` when the gather raises (cancellation included), as well as after assembly |
| 6 | P2: restoring the original content before assembly lost valid attribution | `carry_held` compares the defensive copy's own content with the call's serves, and holds the copy with that digest |

The engine's supply check also compares scored fields by type (`_typed_mapping_equal`). CI at `73b80d68` was green, the data engine receipt step and the M1 run included. In the push-event run, the advisory whole-suite job reached its 25-minute limit; its pull-request twin passed in 24 minutes. That job's limit is now 40 minutes, and it stays advisory. The local 300-request M1 test passed at `73b80d68`. No merge, deployment or activation follows from this revision.

## 24. Revision after ChatGPT's eighteenth review (HOLD at `82222ff9`)

Its eighteenth regression file is added unchanged as `tests/test_v6_receipt_review_82222ff9.py` (SHA-256 `0c1b2a82…977d`, 66 tests, final newline kept). The first inline copy lacked three characters, and ChatGPT confirmed and re-pasted it. All eighteen review files pass. CI at `82222ff9` was green, including the whole suite in 35 min 54 s and the M1 run. ChatGPT also offered the diff of its own experiment. Part of it could not be transferred through the browser, so these changes were written independently.

| # | Finding | Change |
|---|---|---|
| 1 | P1: production could publish a different row than the receipt read. A list or tuple subclass yielded other rows than its storage holds | `_plain_rows` reads a list or tuple subclass through the built-in iteration only when the subclass overrides none of `__iter__`, `__getitem__`, `__len__`, `__reversed__`, `__bool__` and `__contains__`, so what the receipt reads is exactly what production iterates. Any override raises `ReceiptUnreadable` inside the guard: the evidence is poisoned, nothing is read, and the published rows are unchanged |
| 2 | P1: duplicates yielded through overridden iteration escaped detection | Covered by 1: such a result is never read, so it can never certify a surviving row |
| 3 | P1: receipt processing still called container overrides (binary subclasses' `__len__`/`__bytes__`, a `UserList`'s or list subclass's `__str__`) | Binary data is read only when its type is exactly `bytes` or `bytearray` (`_fits`, `_encoded_iter`, `encode_value`). `_row_symbol` and `_symbol_text` convert only exact `str`, `int`, `float` and `bool`. `_plain` never converts another value: for a row value it is a marker that equals no other, while configuration readings keep their deterministic form (`strict=False`) |
| 4 | P1: nested set order and binary subclass metadata were indistinguishable | The structure digest also records, recursively, the iteration order inside set members that are tuples or frozensets (`_feed_member_order`). A binary subclass is an encoding issue, so its row never matches |
| 5 | P2: an exception during assembly kept per-call serve records | `_get_enriched_quotes_body` wraps both the gather and the assembly in one `try/finally` that calls `call_done`; the context reset stays around the gather |
| 6 | P2: unrelated unreadable serves made the advanced route's legitimate rows unverifiable | The advanced route's extraction records, in its one pass, the object each row was copied from (`_RC_ADV_SOURCES`, opted-in requests only), and `_receipt_bind_rows` binds through those pairs (`Collector.bind_rows`), so a `dict(x)` copy keeps its origin. Genuinely untracked copies keep the restriction |

No merge, deployment or activation follows from this revision.

## 25. Revision after ChatGPT's nineteenth review (HOLD at `628e5530`)

Its nineteenth regression file is added unchanged as `tests/test_v6_receipt_review_628e5530.py` (SHA-256 `5578f373…f951`, 64 tests, final newline kept). All nineteen review files pass. CI at `628e5530` was green, and the local M1 run on it passed. ChatGPT also offered the patch of its own experiment. Part of it could not be transferred through the browser, so these changes were written independently.

| # | Finding | Change |
|---|---|---|
| 1 | P1: the duplicate check converted application symbol objects before production built its quote map, so the published score could change | `_pr_quote_duplicates` names a quote only through `_pr_quote_key` and `_pr_symbol_name`, which convert exact `str`, `int`, `float` and `bool` values. Any other value is a marker that makes every name of the fetch ambiguous, and it is never converted or tested for truth. Field names are read only when they are exact `str` |
| 2 | P1: a dict subclass's public views could add a duplicate key that its storage lacks | `_base_items` reads a dict subclass through `dict.items` only when it overrides none of `__iter__`, `__getitem__`, `__len__`, `__contains__`, `__reversed__`, `__bool__`, `keys`, `items` and `values`. Otherwise it raises `ReceiptUnreadable`: the evidence is poisoned and nothing is read. A subclass that overrides only `get` still reads like the built-in, so production's single lookup keeps working. Keys are named with `_symbol_text` in `ambiguous_keyed` and `_receipt_symbol_forms`, never converted |
| 3 | P1: failures to record the advanced route's sources were swallowed, and the content fallback could then certify a discarded row | Every row the advanced extraction returns is a `dict(x)` copy recorded in that pass. `_receipt_bind_rows` therefore raises inside the guard (poisoning the receipt, rows unchanged) whenever the rows lack exactly one recorded source each, and the route never binds those rows by content alone |
| 4 | P1: diagnostic encoding still ran application conversions (unsupported mapping keys, date and datetime subclasses, application time zones) | Only exact `date` and `datetime` are encoded, and a datetime only with no time zone, a built-in `timezone` or a standard-library `ZoneInfo` (`_builtin_temporal`, also used by `_plain`). Only an exact `Decimal` is encoded. A key that is not exact text is named by `_key_name`: a built-in scalar by its built-in text, anything else by its type alone, never converted. `_mapping_key_plan` reads converted entries by position through the mapping's own items, so no key is hashed again. `_ContentView` iterates its row's own entries and never hashes a key that is not text. `_plain` names row keys the same way (`_plain_key`) |
| 5 | P2: passive list and tuple subclasses lost verification because `getattr` raised for methods the base lacks | `_reads_like` compares the methods statically (`inspect.getattr_static`), with the same missing-value sentinel on both sides |
| 6 | P2: a source changed after the advanced route copied it made the correct copy unverifiable | `Collector.bind_rows(copies=True)` compares each copy with the digest its source had when it was held (`_held_digest`): a change after the copy does not reach the copy, and a change before the copy does |
| 7 | P2: recursive member encoding kept each level's canonical bytes, raising the M1 peak | Both loops release the encoded bytes before descending |
| 8 | P2: distinct published representations still matched (one-element NumPy arrays; frozenset datetimes differing in fold or zone name) | Only NumPy's own scalar types are encoded as NumPy scalars, so an array is unrepresentable. Inside a frozenset, which the route publishes as its text, the structure digest also records each member's exact type and a datetime's fold and built-in zone text. A set is published as a list of values and gets none of this |

No merge, deployment or activation follows from this revision.

## 26. Revision after ChatGPT's twentieth review (HOLD at `3ef3c4d4`)

Its twentieth regression file is added unchanged as `tests/test_v6_receipt_review_3ef3c4d4.py` (SHA-256 `12507e85…93dc`, 84 tests, final newline kept). All twenty review files pass. CI at `3ef3c4d4` was green, and the local M1 run on it passed. ChatGPT's experimental patch was not used; these changes were written independently.

| # | Finding | Change |
|---|---|---|
| 1 | P1: receipt-only key operations (re-hashing top-level keys, the timestamp-exclusion lookup, the streamed encoder's name lookup) could run application `__hash__`/`__eq__` and change the published score | `row_content_digest` encodes the content view itself. `_ContentView` counts exclusions by iterating its own keys (exact text only). A mapping with a key of any type but exact text or a built-in scalar (`_unsafe_keys`) is not encoded by either encoder: it becomes `{"$unrepresentable": "keys"}`, so its entries are never read by name. The streamed name list is built from the exact-text keys and the conversion plan alone. Fields are read by name (`scored_fields`, `identity_fields`, `_row_symbol`, the settlement flag) only from such readable rows (`_readable_row`) |
| 2 | P1: a field-name subclass's `lower()` ran and its answer was cached across requests | `_is_symbol_field` classifies and caches exact text only. `row_symbols` names a field of any other type (except built-in scalars) `<UNCHECKED:FIELD>`, which makes every name of the row ambiguous |
| 3 | P1: public views supplied through instance attributes or `__getattribute__` escaped the subclass check | `_reads_like` also checks each named method on the instance itself (statically) and refuses a class that overrides `__getattribute__` or `__getattr__`. Subclasses that override only `get()` still pass |
| 4 | P1: an exact `timezone` holding a text-subclass name or a timedelta-subclass offset ran their `repr` | `_zone_parts` reads a zone's stored values (`__getinitargs__` for a built-in fixed offset, `key` for `ZoneInfo`) and accepts only exact `timedelta` and `str`. Otherwise the datetime is unrepresentable. No zone `repr` is ever built |
| 5 | P1: the copy comparison could truth-test an application symbol after the source changed | Copies and transformations are told apart when they are recorded. A symbol-map row whose symbol the extraction inserted is recorded as `SymbolInserted(source)`, and only that kind of row is compared under the insertion rule. That rule requires exact text keys on both sides and an exact non-empty `str` symbol, never truth-tested |
| 6 | P2: valid copies lost attribution after their source was reused (both routes, held and untracked) | `bind_rows` attributes every genuine `dict(source)` copy through `lineage_of(source, digest_now=<copy digest>)`. A held source lends its lineage only when the copy has the held content, and an unheld one binds the copy by its content |
| 7 | P2: dictionary-valued symbols escaped the unchecked rule | `row_symbols` checks the symbol field before recursing, so a mapping, list or tuple under a symbol field is a marker |
| 8 | P2: NumPy temporal scalars lost their unit | `datetime64` and `timedelta64` values are unrepresentable |
| 9 | P2: a long zone name raised the M1 peak | The frozenset member digest feeds the zone's stored parts and streams the name in bounded slices |

No merge, deployment or activation follows from this revision.

## 27. Revision after ChatGPT's twenty-first review (HOLD at `06614afe`)

Its twenty-first regression file is added unchanged as `tests/test_v6_receipt_review_06614afe.py` (SHA-256 `b17ff4a1…300c`, 51 tests, final newline kept). All twenty-one review files pass. CI at `06614afe` was green, and the local M1 run on it passed. ChatGPT's experimental patch was not used; these changes were written independently.

| # | Finding | Change |
|---|---|---|
| 1 | P1: requiring the settlement flag to be exactly `True` disagreed with the engine, which tests its truth value, so a truthy non-boolean flag let a settlement scoring verify without a publication choice | The canonical scorer tests the flag once, as before (`_pr_settling = bool(...)`). That decision is passed to `Collector.scoring`, `trajectory_scored` and `stamp` (`settling=`). Without a decision, `_settling` uses the truth value of a built-in scalar and counts anything else as settling, which means a publication choice is required |
| 2 | P1: `_pr_quote_key` looked keys up before checking that the quote's keys were safe | `_pr_quote_duplicates` reads a quote by name only when it is a `_readable_row`. Other quotes are already marked ambiguous by `ambiguous_symbols` |
| 3 | P1: symbol-map recording rebuilt a mapping from the application's keys | `_rc_record` decides ambiguity directly on the recorded pairs (`ambiguous_pairs`), and `ambiguous_keyed` delegates to it |
| 4 | P1: the key-type check `type(k) not in (...)` could run a metaclass's `__eq__` | Every type-membership test uses identity (`_type_in`), including the key, container, scalar and text-safe checks |
| 5 | P1: a class that shadows `__dict__` hid instance attributes from the static inspection | `_reads_like` refuses any class whose `__dict__` entry, read from the classes' own namespaces, is not the standard descriptor (`_namespace_shadowed`). Subclasses that override only `get()` still pass |
| 6 | P1: symbol insertion re-read the source's later state | During an opted-in extraction, the route checks the copy itself right before the insertion and records `SymbolInserted(source)` only when the copy had no symbol field (`_rc_symbol_absent`). The row without its inserted symbol, which is the copy as made, is attributed through the source like any copy, against what the source held (`_inserted_digest`). `_extracted_from` is removed |
| 7 | P2: the insertion marker was built on unrequested requests, and a failure there broke the extraction | `_rc_map_source` records only during an opted-in extraction, and any failure marks the recording failed without touching the rows |
| 8 | P2: unkeyed file-backed zones inside a frozenset matched despite different published text | Inside a frozenset, an unkeyed `ZoneInfo` feeds a mark that equals no other, so the row never matches. Plain sets, which are published as ISO text, are unaffected |

No merge, deployment or activation follows from this revision.

## 28. Revision after ChatGPT's twenty-second review (HOLD at `7ba1f226`)

Its twenty-second regression file is added unchanged as `tests/test_v6_receipt_review_7ba1f226.py` (SHA-256 `f70fc6db…3d96`, 118 tests, final newline kept). All twenty-two review files pass. CI at `7ba1f226` was green, and the local M1 run on it passed. ChatGPT's experimental patch was not used; these changes were written independently. As ChatGPT asked, the two lifecycle findings came first.

| # | Finding | Change |
|---|---|---|
| 1 | P1: a refused rescoring of the same dict left the earlier pending stamp standing, so the cached row verified | A scoring attempt begins by dropping what the object carried, before any capture, refusal, fallback or early return. The task's pending stamp goes (`stamp_invalidate`), and so do the request's lineage and choice (`Collector.invalidate`). `Collector.scoring` also drops them for every path except holdback |
| 2 | P1: fresh-scoring lineage was keyed by bare object ids, so a reused id, a carry into a scored buffer and an obsolete choice could each lend evidence | Lineage and choices are now held with their objects in bounded ordered tables (`_bounded_put` / `_bounded_get`, checked with `is`; past `MAX_TRACKED_OBJECTS` the oldest object loses its evidence). `written` clears a superseded choice. `carry` clears the destination's own evidence before carrying the source's |
| 3 | P1: numeric subclasses survived `_plain` and their `__eq__` decided comparisons | `_builtin_scalar` reads a subclass of int, float or str through the base type's own conversion. `_plain` and `_typed_equal` compare only exact built-in values |
| 4 | P1: a metaclass that supplied `__dict__` hid overridden views | `_class_chain` refuses any metaclass other than `type` (for the class and every class in its order). It reads class namespaces through type's own descriptors and refuses namespace keys that are not exact text or a replaced instance-namespace descriptor. `_reads_like` looks names up only in those validated namespaces and in the instance dict obtained through the standard descriptor, with exact-text keys |
| 5 | P1: namespace lookups and type-name reads still ran application code | Same as row 4 for namespaces. Type names, qualnames and modules are read through type's own descriptors and used only when they are exact text (`_type_name`, `_type_qualname`, `_type_module`) |
| 6 | P2: evidence identity ignored publication obligations | `_evidence_identity` includes `choice_required` and `settlement_active` for fresh and stamped evidence |
| 7 | P2: scalar subclasses inside frozensets could publish different text under one digest | Inside a frozenset, a member whose type is not a built-in that publishes deterministically (or one of NumPy's own types) feeds a mark that equals no other |
| 8 | P2: large text subclasses exceeded the memory budget | `_text_cost` and `_canonical_iter` read text through `str`'s own length, character-class and slice methods. A subclass is estimated and streamed like exact text, and is never copied whole |
| 9 | P2: quote duplicate detection built oversized temporary strings | The field loop uses the bounded `_is_symbol_field`. Symbol values use `_symbol_text`, and a long symbol is a marker before any normalization |

No merge, deployment or activation follows from this revision.

## 29. Revision after ChatGPT's twenty-third review (HOLD at `b52adfb7`)

Its twenty-third regression file is added unchanged as `tests/test_v6_receipt_review_b52adfb7.py` (SHA-256 `d63c84d5…68a4`, 110 tests, final newline kept). All twenty-three review files pass. CI at `b52adfb7` was green, and the local M1 run on it passed. ChatGPT's experimental patch was not used; these changes were written independently. As ChatGPT asked, the two findings that use ordinary dictionaries came first.

| # | Finding | Change |
|---|---|---|
| 1 | P1: an awaited child task's rescoring left the parent task's earlier pending stamp standing | `stamp_invalidate` and `carry_stamp` drop pending stamps for the exact object in every task's table (`_drop_pending`: one id lookup per task holding stamps) |
| 2 | P1: settlement could borrow another row's first pass when rows of the same symbol were scored in between | Stamps: the trajectory keeps pass 1 per object (bounded per symbol). A published run and a choice that publishes the object itself use that object's own pass 1, and fall back only to a unique pass 1 of the symbol when the object itself was not scored (`_pass1_of`). Receipt: `settle_run` records the scoring the entering object carried (`entry_seq`). `_contributing_events` uses exactly that scoring, or a unique same-symbol pass 1 when there is none |
| 3 | P1: on the engine-only sheet path, a dict subclass exposed a stamped row in storage while production iterated another | The merge's supply check requires a validated sequence (`Collector.check_supplied_sequence`). `_rows_of` reads an envelope only when it is a dict that reads like the built-in and has safe keys |
| 4 | P1: a holdback returned before invalidation | Invalidation now precedes the holdback branch, and `Collector.scoring` drops evidence for every path |
| 5 | P1: carrying into a previously stamped destination kept its old stamp | `carry_stamp` drops the destination's stamps first |
| 6 | P1: `isinstance` could read an application `__class__` | Containers and scalars are dispatched on the actual type through its MRO, read with type's own descriptor (`_subtype`, `_mapping_type`, `_static_names`) in `_plain_rows`, `_rows_of`, `_fits`, `encode_value`, `_plain` and `_builtin_scalar` |
| 7 | P1: Enum `.value`, dataclass field reads and an infinite-float comparison ran application code | An Enum member's value is read from its own namespace through the standard descriptor, accepting only the standard Enum metaclass (`_enum_value`). Dataclasses are traversed only for the process's own configuration. `_encode_scalar_float` works on the exact float |
| 8 | P1: the module descriptor compared namespace keys | `_type_module` reads the module name only when every key of the type's namespace is exact text |
| 9 | P2: projected scored text subclasses were copied whole | `_builtin_scalar` copies a text subclass only up to `MAX_SCALAR_TEXT` characters. A longer one becomes a value that equals nothing, and `_plain` turns it into a unique marker |

No merge, deployment or activation follows from this revision.

## 30. Revision after ChatGPT's twenty-fourth review (HOLD at `cdfe4ee9`)

Its twenty-fourth regression file is added unchanged as `tests/test_v6_receipt_review_cdfe4ee9.py` (SHA-256 `0063a3b1…4335`, 149 tests, final newline kept). All twenty-four review files pass. CI at `cdfe4ee9` was green, and the local M1 run on it passed. ChatGPT's experimental patch was not used; these changes were written independently. As ChatGPT asked, P1-1, P1-3 and P1-5 came first.

| # | Finding | Change |
|---|---|---|
| 1 | P1: a scorer input holding scalar subclasses (a str-valued Enum member, a float subclass) was recorded as plain values, so a replay did not reproduce the published score | Scorer-input capture (`Collector.capture`, `capture_for_stamp`, `_input_digest`) runs in a capture mode (`_capturing`). In that mode a scalar subclass, other than NumPy's own types, is an issue and the record is not replayable. Enum members are never encoded at all. Row content digests are unchanged, because the published form is the built-in value |
| 2 | P1: the weight check re-ran flow detection on application values | `scoring_proof` computes weights only for a replayable input from an exact dict |
| 3 | P1: a unique same-symbol pass 1 stood in for an unrelated row | The unique fallback is removed. Pass 1 belongs to the exact object, recorded by id and guarded by its settlement source fields, or carried to it explicitly. An object that was not scored itself has a pass 1 only when its whole content equals that scoring's input (a copy made before scoring). The receipt side applies the same rule (`entry_input`) |
| 4 | P1: trajectories survived replacement and rescoring | Pass-1 records hold no rows. They are indexed by object id (`_P1_INDEX`), dropped when the object is rescored in any task, cleared from a carry destination, carried with the stamp, and checked against the object's current source fields |
| 5 | P1: a cache generation already bound to a stamp kept it after the cached dict was rescored | Bound stamps are indexed by the stored object's id (`_BOUND`). A scoring attempt or a carry into that object retires them (`_retire_bound`) |
| 6 | P1: a detached-context rescoring left another request's fresh lineage | Collectors register themselves in `_ACTIVE_COLLECTORS`. `invalidate_everywhere` runs at the start of every scoring attempt, in any context. It invalidates every collector's lineage and choice, every task's pending stamp and pass-1 record, and bound stamps, and it costs almost nothing when nothing observes. Collector lineage is also guarded by the object's source fields, so a buffer whose inputs were replaced without a rescoring carries none. `carry_stamp` invalidates the destination in every collector |
| 7 | P1: sequences iterable only through `__getitem__` evaded duplicate detection, and `typing.Mapping` was used for MRO checks | `_plain_rows` refuses any type that defines `__iter__` or `__getitem__`. MRO checks use `collections.abc.Mapping`, and registered mappings such as mappingproxy are recognized from their classes' `keys` and `__getitem__` |
| 8 | P1: remaining Mapping checks could hash an application metaclass | `row_symbols` and `_pr_quote_duplicates` dispatch on the actual type (`_mapping_type`) |
| 9 | P2: settlement-off decisions imported another row's run | Trajectory runs record their owner (object id and source fields). A choice that publishes the object itself counts only its own runs. On the receipt side, a non-settled choice binds only a run whose entry is the object's own evidence |
| 10 | P2: pass-1 ownership retained whole rows (and their tasks) | No row is held. Records are ids, source digests and evidence tuples, and the index holds weak task references |
| 11 | P2: Enum payloads exceeded M1 | Enum members are unrepresentable without reading or sizing their value |
| 12 | P2: frozenset type names were encoded before truncation | Module and qualified names are sliced before encoding |

No merge, deployment or activation follows from this revision.

## 31. Revision after ChatGPT's twenty-fifth review (HOLD at `2958fbd0`), under the ZQ-26 acceptance contract

Before this round the owner delegated a scope decision, and ChatGPT confirmed the resulting acceptance contract (ZQ-26) with four clarifications. From this round on, findings are judged against it:

- **A. Verify set.** Rows built only from exact built-in types (dict, list, tuple, str, int, float, bool, None, plus exact NumPy float64 and int64) on the engine's own paths: fresh fetch, cache hit, external-rows merge, page backfill, analyst block, and settlement off, observe and enforce, including the engine's own post-scoring enrichment. They must verify, within the existing evidence limits, with valid provenance, a supported configuration and no genuine ambiguity. Losing verification there is P1.
- **B. Everything else** (subclasses of built-ins, custom Mapping or Sequence types, metaclass tricks, proxies, other NumPy values) is refused safely with a reason. The business output must not change, nothing may raise into the request, and M1 must hold. Making these inputs verify is out of scope. A synthetic case that already fails closed is not a finding, and missing diagnostic detail alone is P2.
- **C. Always P1, whatever the input:**
  - a false verified result (verification covers scorer-input ownership, contributing passes, the cache generation and the recorded clock-free output digest, not a matching overall score);
  - the receipt changing a published value;
  - an exception escaping into the request path;
  - a reproducible M1 violation or an uncapped receipt allocation;
  - a secret leak.
- **D.** Everything else is P2 or P3 and moves to a follow-up PR without blocking the merge.
- **E.** The merge rule is unchanged: no open P1 at the reviewed head, required checks green, and M1 passed.

### Regression file and fixture changes

Its twenty-fifth regression file is added unchanged as `tests/test_v6_receipt_review_2958fbd0.py` (SHA-256 `f9174223…a3ac`, 82 tests, final newline kept). On `2958fbd0`, 40 of the 82 cases failed. ChatGPT's experimental patch was read where the browser link showed it, but it was not applied, because parts of it were blocked; these changes were written independently.

Two committed fixtures change:

- **`test_v6_receipt_review_fde42287.py::test_duplicate_settlement_pass_is_not_chosen_by_read_order`** (approved by ChatGPT). The fixture now starts settlement on the object that received the first score. Before, it scored a temporary copy and settled the untouched original, which relied on the input-matching rule removed below. Every assertion is unchanged.
- **`test_v6_receipt_review_59d23cdd.py::test_batch_after_restore`**, submitted for ChatGPT's confirmation. In the `restored` case, the test itself replaces the cached buffer's market cap in place, an intervening read observes it, and the original value is restored before publication. With stamps now guarded by the observed inputs, that intervening read correctly carries no stamp, and the row is refused (`ambiguous_serves`). The mutation is outside the engine's own paths, so ZQ-26 B applies. The case now expects that refusal. The `none` and `changed` cases are unchanged.

### Changes

| # | Finding (ZQ-26 class) | Change |
|---|---|---|
| 1 | P1-1: an unrelated scoring with the same input established pass 1 (C) | Input matching is gone (`_input_digest`, `entry_input`). On the stamp side, pass 1 is owned by the stamp the task holds for the exact object: one made by its own scoring, or explicitly transferred by `carry_stamp`, while its guard holds (`_pass1_of(task, row)`). On the receipt side, `settle_run` records only the scoring the entering object carries (`entry_seq`), and `_contributing_events` uses exactly that scoring or nothing |
| 2 | P1-2: the guard covered only settlement source fields, so replacing an observed scorer input such as ROE kept earlier evidence (C) | The guard (`_source_digest`) now covers the settlement source fields plus every scorer input the engine observes rather than generates (`_OBSERVED_SCORER_INPUTS`: every name `core.scoring._get` reads, aliases included, except the forecasts, confidences and scores the engine regenerates). It is streamed. Collector lineage, pending stamps, carried stamps and bound cache stamps all use it |
| 3 | P1-3: stale pending, carried or bound stamps survived buffer replacement (C) | Pending stamps carry the guard taken at scoring time: `(row, stamp, guard)`. `cache_written` binds a stamp only while the object still matches that guard, and stores the guard with the side-table entry. `lookup_stamp(key, generation, row)` returns the stamp only while the served object still matches it. `carry_stamp` transfers a stamp only from an object that still matches, and the copy's own inputs guard it from then on |
| 4 | P1-4: rescoring an already served buffer kept its serve evidence (C) | `Collector.invalidate`, reached through `invalidate_everywhere` at the start of every scoring attempt in any context, also denies the held record of that buffer, marks its earlier content as no longer attributable by content, and drops its per-call serves |
| 5 | P1-5: a runtime Mapping check hashed an application metaclass and changed the score (C) | The collector's row-facing checks (`_hold`, `note_served`, `carry_held`, `lineage_of`, `bind_rows`, `bind_published`) dispatch on the actual type (`_mapping_type`). The trajectory reads only exact readable dicts |
| 6 | P1-6: sequence types whose method names are str-subclass namespace keys concealed duplicates (B/C) | `_static_names` counts a namespace key that is not exact text as defining the name, so such a type is refused instead of being read as if it lacked the method |
| 7 | P1-7: NumPy text replayed differently (B/C) | Only NumPy's float64 is recorded as its built-in value (`_numpy_own`). Every other NumPy text or number subclass makes a capture unreplayable, so it is refused. This was confirmed on the pinned NumPy |
| 8 | P2-1 (now P1, A): legitimate phase DD enrichment lost verification | The engine takes the guard before phase DD and calls `note_enrichment` after it. The guards this exact object holds, in the request's collector (`Collector.advance_guard`) and in the task's pending stamp, advance from the earlier inputs to the new ones. A guard that had already diverged (the buffer was replaced first) stays as it was |
| 9 | P2-2 (now P1, C): the source fingerprint materialized large fields | The guard is streamed, and a row whose guarded fields would exceed `MAX_SOURCE_COST` (256 KiB, estimated without application code) has no guard, so it keeps no evidence by identity |
| 10 | P2-3 (now P1, B/C): Enum projection expanded payloads | A projected Enum member whose stored value is not a built-in scalar becomes a unique marker, and its payload is never read |
| 11 | P2-4 (now P1, C): copy transfers grew the pass-1 table past its bound | The per-symbol pass-1 table and its id index (`_P1_INDEX`, `_index_pass1`, `_drop_pass1`) are removed. A transfer moves the one pending entry, so nothing grows |
| 12 | P2-5 (now P1, C): a structured diagnostic changed the replay digest | Captures go through `_capture_parts`. When the scorer's error-class diagnostic is present and is not a built-in scalar, the record is unreplayable, so it is refused |

Two other changes:

- Collectors register in `_ACTIVE_COLLECTORS` only once fully built, and they register, leave and are iterated under `_COLLECTORS_LOCK`.
- The test reset also clears `_BOUND`.

The build timing test T2 measured about 0.09 s on this round's local machine for both `2958fbd0` and this revision, so it is environmental. CI runs it as before.

No merge, deployment or activation follows from this revision.

## 32. Revision after ChatGPT's twenty-sixth review (HOLD at `ea130f03`), under ZQ-26

ChatGPT confirmed both fixture changes of section 31. The `restored` case now also asserts `ambiguous_serves` explicitly. Its twenty-sixth regression file is added unchanged as `tests/test_v6_receipt_review_ea130f03.py` (SHA-256 `32dc983e…9470`, 65 tests, final newline kept). On `ea130f03`, 44 of the 65 cases failed. ChatGPT confirmed the design below before it was built: guard every name the scorer reads, and advance the guard explicitly across the engine's own synchronous transformations instead of excluding fields. Its narrower experimental patch was not used.

| # | Finding (ZQ-26 class) | Change |
|---|---|---|
| 1 | P1-1 and P1-2: scorer inputs outside the guard let a replaced first pass, or a replaced confidence input, keep earlier evidence (C). Examples: camelCase aliases, `ai_confidence`, `expected_return_12m`, `data_sources`, `providers`, `forecast_confidence` | `_OBSERVED_SCORER_INPUTS` is now every row name `core.scoring.compute_scores` can read. That is each literal of its `_get`, `_get_float` and `.get` calls, and each name list, in `compute_scores` and every module function it reaches: 118 names, generated forecasts and `warnings` included. The new `tests/test_v6_receipt_guard_inventory.py` derives the same inventory from the scorer's source, requires every name to be guarded, and checks that each name changes the guard |
| 2 | The wider guard must survive the engine's own transformations (A) | Guards advance only conditionally, through `_advance_guard`: a guard advances only if it still equals the digest taken immediately before the transformation, with no await in between. The advance covers the request's lineage, the task's pending stamp, the task's settlement-run owners and the stamps bound to cache generations. Synchronous guard spans (`span_begin`, `span_add`, `span_advance`, `span_end`) wrap the transformations: phase DD (`note_enrichment`); the settlement pass, where the settled candidate joins once its run is over and `_pr_settle_choice` advances before the choice consumes the evidence; the post-copy steps from the analyst block to the cache write; and the cache hit's re-application (`_fc_tuple_finalize`, `_apply_analyst_trend_block`, `_engine_bc_boundary_policy`). Both factory spans close in `finally` blocks, before any await |
| 3 | P1-3: collector-free cache priming bypassed the diagnostic refusal (C) | `capture_for_stamp` uses `_capture_parts` |
| 4 | P1-4: the 256 KiB guard estimate refused eligible rows (A) | The cap is gone. The guard streams every text and byte value in slices (`_guard_parts`), so a long field costs no extra memory and never blocks verification. Only exact built-in types and NumPy's own numeric scalars are read; any other type leaves the row without a guard (B) |
| 5 | P1-5: structured values in scalar A5 fields were projected recursively (C) | `scored_fields` and `identity_fields` project through `_plain_scalar`. A container or any other structured value becomes a unique marker without being expanded |
| 6 | P1-6: NumPy scalars other than int64 and float64 verified (B/C) | In a capture, any other NumPy scalar makes the record unreplayable |

No merge, deployment or activation follows from this revision.

## 33. Revision after ChatGPT's review of `fd2d0d94` (HOLD, seven P1 findings), under ZQ-26

ChatGPT's regression file for this review (`test_v6_receipt_review_fd2d0d94.py`, 80 tests) could not be transferred unchanged: the browser link withheld one part of it. It is therefore not in the repository. Claude ran the transferable cases locally with that part replaced by its own (42 of 80 failed on `fd2d0d94`, all 80 pass on this head). Claude also wrote `tests/test_v6_receipt_fd2d0d94_regressions.py` (49 tests, 32 fail on `fd2d0d94`) to cover the same seven findings independently. ChatGPT is asked to run its own file on this head. ChatGPT's experimental patch was not applied: each fix below was written independently.

| # | Finding (ZQ-26 class) | Change |
|---|---|---|
| 1 | P1-1: a name the scorer reads through an imported helper was outside the guard. `core.financial_units.margin_value` reads `MARGIN_UNIT_KEY` (`_margin_unit_basis`) (C) | `_margin_unit_basis` is guarded. `tests/test_v6_receipt_guard_inventory.py` now follows functions reached through imports from other core modules and resolves module string constants (in this module or imported into it). For a helper module it counts only reads of the row parameter. A presence test (`KEY in row`) counts when its key is a named constant |
| 2 | P1-2: settlement state and the raw model basis were outside the guard. Two scorings that differ only in a confidence-provenance marker, or only in the raw intrinsic value behind the same capped display, could exchange buffers (C) | The guard also covers the scored fields (`SCORED_FIELDS`), `_f7_conf_derived`, `_f7_conf_synthetic` and `_intrinsic_display_basis` (`_GUARDED_STATE`). The transient `_f7_settlement_active` flag is not guarded. The stamp already records it at scoring as `settlement_active`, which is never a pass 1. What the flag changes in a scoring is the derived marker, which is guarded. Guarding the flag itself would contradict the approved `06614afe::test_settle_flag` and `fde42287::test_duplicate_settlement_pass_is_not_chosen_by_read_order` |
| 3 | P1-3: a transformation that reproduces the recorded names after an independent buffer replacement restored the evidence: phase DD synthesizing `market_cap`, or the cache hit's analyst block (C) | `transform_begin`, `span_begin` and `span_add` first call `_retire_mismatched`. Every guard the object holds that no longer equals its current guard (or that cannot be guarded now) retires its evidence: the collectors' lineage and choice, every task's pending stamp, settlement-run ownership (owner set to a value no digest equals) and bound side-table stamps. Phase DD takes its guard with `transform_begin` |
| 4 | P1-4: a settled candidate's own steps after its scoring changed guarded names outside any advancement: alias and raw-model restoration, the end of settlement, display capping and marker strip (A) | `_f7_settle_result` advances the candidate's guards explicitly around each step: `_pr_transform_begin` and `_pr_transform_end` around alias and raw restoration; phase DD with its own advancement; the in-settlement flag pop; display capping and marker strip on the stable candidate. All steps are synchronous, with no await in between |
| 5 | P1-5: nested mappings in a guarded field each held a sorted name list, so six levels of 180,000 names exceeded M1 | `_guard_parts` charges every mapping's names to one budget shared with the mappings enclosing it (`MAX_STREAMED_KEYS`, the capture's own rule). A value past the budget leaves the row without a guard (B), which the capture would refuse anyway |
| 6 | P1-6: `_warning_parts` split the whole warnings text (M1) | It now scans incrementally with `str.find` and a whitespace search in place (the same Unicode whitespace as `str.strip`). Each part copies at most 200 characters, and the scan stops after `MAX_WARNING_PARTS`. Output is identical to the previous split (randomized equivalence test) |
| 7 | P1-7: a scorer capture accepted tagged types outside the verify set (B) | Inside a capture (`_capture_refuses`), `Decimal`, `date`, `datetime`, `bytes`, `bytearray`, `set` and `frozenset` make the record unreplayable without being iterated, so the row is refused with a reason. Outside a capture (content digests) their tagged encodings are unchanged. ChatGPT-approved fixture changes: `f0c8d60e::test_conversion_keeps_types` now stores an exact float, keeps the exact-float positive control, and adds a Decimal original that is always refused. `ec1912db::test_binary_depth_matches_reference_encoder` keeps the reference encoder's depth rule outside a capture, refuses bytes inside one at any depth, and adds a list-of-floats positive control |

Local results on this head:
- Receipt suite with heavy tests: green, see the PR body.
- Related suites: green except T2, which passes when run alone; its timing is environmental here and CI runs it.
- `ci.yml` suites: 2845 passed.
- Workflow audit: 0 errors.

No merge, deployment or activation follows from this revision.

## 34. Revision after ChatGPT's review of `b569f781` (HOLD, five P1 findings), under ZQ-26

ChatGPT ran its unchanged `fd2d0d94` file on `b569f781` (80 passed) and confirmed both fixture changes of section 33. Its regression file for this review was transferred unchanged and is added as `tests/test_v6_receipt_review_b569f781.py` (SHA-256 `2b85f5ed…7872e`, 64 tests, final newline kept). On `b569f781`, 46 of the 64 cases failed. ChatGPT's experimental patch was read where the browser link allowed, and each fix below was written independently.

| # | Finding (ZQ-26 class) | Change |
|---|---|---|
| 1 | P1-1: excluding `_f7_settlement_active` let a replacement in another settlement state, which decides phase DD's display cap, keep earlier evidence (C) | The guard takes the effective settlement state (`_settling`). The flag absent, `False` or `0` is inactive; any other value is active. The flag key itself is not hashed, so only a real change of state changes the guard. The legitimate transition from active to cleared is allowed in two ways. The engine's own pop is wrapped as a transformation (section 33). An explicit settled choice (`stamp_choice`) moves an active candidate's guard to the cleared state only when the guard taken as active (`finishing=True`) equals the stamp's, that is, only when the flag is the only change. The stamp keeps `settlement_active`, so it is never a pass 1 |
| 2 | P1-2: an active settlement scoring could qualify as the first contributing pass of a non-settled publication on the fresh path (C) | `_contributing_events` returns None for a non-settled choice whose evidence is a settlement iterate. The cached path already refused it (`_pass1_of`) |
| 3 | P1-3 and P1-4: phase DD reads fields outside the scorer inventory (`shares_outstanding`, `recommendation`, `recommendation_source`, `forecast_source`, ...). Two scorings with different histories could leave equal scorer-read names after both completed phase DD (C) | The guard is the complete readable row state: every field, sorted, streamed with `_guard_parts`, with the row's own name list charged to the shared M1 budget. Values outside the exact built-ins use the receipt's tagged content encoding, never the scorer capture's replay rules, because the guard compares one object's state over time. A value it cannot represent leaves the row without a guard (B). One narrow allowance: at the cache write, a cache timestamp (`last_updated_utc`) added since the stamp, where there was none, binds with the current guard. This is self-certifying: the digest without the timestamp equals the stamp's only if the timestamp was absent then. A changed timestamp, or one added together with any other change, is refused |
| 4 | P1-5: oversize receipts were serialized whole before the M3 refusal (M1) | `_plain_json` takes the receipt's remaining room and checks each E3 field in parts (`_canonical_iter`) against it. The rows' E3 fields share one `MAX_RECEIPT_BYTES` budget, and a field that would not fit raises `ReceiptOversize` at once. The signed body is serialized one top-level section at a time (the same bytes as `canonical_bytes(body)`) and refused as soon as it would exceed `MAX_RECEIPT_BYTES`; each section is bounded on its own, and the build is no slower than before (T2). Calls outside the receipt build (the proof's consumed settings) keep the unbudgeted check |

Two older fixtures set `scoring_errors` after scoring and outside the engine: `82222ff9::check_published` (shared by the `06614afe`, `628e5530` and `7ba1f226` files) and `59d23cdd::test_published_types`. Under the complete-state guard that is a buffer change, and it would be refused. The fixture change, approved by ChatGPT in its review of `1e8aa660`, sets the value as one of the engine's own transformations (`transform_begin`, then `note_enrichment`). The guard then advances, and the published-row match alone decides each case, as those tests intend; their assertions are unchanged.

Claude's `tests/test_v6_receipt_b569f781_regressions.py` (12 tests) covers each allowed transition together with the case it refuses.

No merge, deployment or activation follows from this revision.

## 35. Revision after ChatGPT's review of `1e8aa660` (HOLD, six P1 findings), under ZQ-26

ChatGPT confirmed that CI on `1e8aa660` is green, including the 300-request M1 run. Locally, M1 passed on `1e8aa660` (21 min). ChatGPT also approved the post-scoring fixture change of section 34. Its regression file for this review was transferred unchanged and is added as `tests/test_v6_receipt_review_1e8aa660.py` (SHA-256 `e236a6c0…a4be2`, 97 tests). On `1e8aa660`, 46 of the 97 cases failed; all 97 pass on this head. Each fix was written independently of ChatGPT's experimental patch.

| # | Finding (ZQ-26 class) | Change |
|---|---|---|
| 1 | P1-1: sorting mapping keys erased an order the sheet uses to choose aliases and nested provider values. Two different scorings left equal dictionaries after phase DD (C) | The guard streams every mapping in insertion order, the row itself included, and never sorts. It also no longer holds a name list, though the shared `MAX_STREAMED_KEYS` budget still applies |
| 2 | P1-2: an empty list, dict or tuple, or a NumPy `int64`/`float64` zero, is inactive to the engine but was active to the guard (C) | `_flag_truth` reads the flag exactly as the engine does (`if row.get(flag)`) for the exact types that can be truth-tested without application code: None, bool, int, float, str, list, tuple, dict, and NumPy `int64`/`float64`. `_settling` uses it. Any other flag value leaves the row without a guard and counts as settling |
| 3 | P1-3: an application float subclass and a NumPy `float64` with the same value got equal guards (C) | The guard's fallback reads only exact tagged types (`Decimal`, `datetime`, `date`, `set`, `frozenset`, NumPy `int64`/`float64`) and tags the exact type name. A subclass, or any other type, leaves the row without a guard (B) |
| 4 | P1-4: a 4.9-million-digit `Decimal` was converted to text in the guard (M1) | A `Decimal` larger in memory than 4 KiB (`sys.getsizeof`) is never converted. It leaves the row without a guard, and `encode_value` marks it unrepresentable |
| 5 | P1-5: a long settlement diagnostic was decoded whole before its budget check (M1) | `_parse_settlement` decodes only from a slice of `MAX_SETTLEMENT_DIAGNOSTIC` (16,384) characters; the engine's own diagnostic is a few hundred. One that does not end within the slice is never decoded, and the receipt is refused as oversize. A short malformed one still reports `parse_error` |
| 6 | P1-6: a large events section was serialized whole before its size check (M1) | List sections of the signed body (events, rows) are serialized one element at a time, each element in parts (`_canonical_iter`), against the remaining `MAX_RECEIPT_BYTES`. The output is byte-identical to `canonical_bytes(body)`, and the build is no slower (T2) |

Claude's `tests/test_v6_receipt_1e8aa660_regressions.py` (5 tests) covers the unit-level rules: guarded order, flag truth, exact tagged types, a large `Decimal` and the bounded diagnostic slice.

No merge, deployment or activation follows from this revision.

## 36. Revision after ChatGPT's review of `77a7a7db` (HOLD, six P1 findings), under ZQ-26

Locally, M1 passed on `77a7a7db` (21 min). ChatGPT's regression file for this review was transferred unchanged and is added as `tests/test_v6_receipt_review_77a7a7db.py` (SHA-256 `189edfaa…95f3b`, 48 tests). On `77a7a7db`, 16 of the 48 cases failed; all 48 pass on this head. Each fix was written independently of ChatGPT's experimental patch.

| # | Finding (ZQ-26 class) | Change |
|---|---|---|
| 1 | P1-1: the timestamp exemptions skipped any value under `last_updated_utc` / `last_updated_riyadh`. A mapping there can supply a published market cap (C) | `_scalar_timestamp` limits both exemptions to None or exact text of at most 64 characters. These are the supply content view (`_ContentView`) and the cache-write clock allowance. Any other value under a timestamp name is content and is guarded and digested like any other field |
| 2 | P1-2: the settlement marker inside a provider's error text cost a valid row its receipt (legitimate loss) | `_settlement_start` recognizes a diagnostic only at the start of `scoring_errors` or right after the engine's own `"; "` separator |
| 3 | P1-3: diagnostics that each fit the per-diagnostic limit could together exceed M1. A cut value could also be recorded (C) | Before decoding, each diagnostic's decoded size is estimated from its bounded slice (containers, member slots and text, counted in place) and charged to one shared `MAX_SETTLEMENT_ALLOCATION` (2 MiB) budget per receipt. A diagnostic past it refuses the receipt as oversize. Only a complete JSON object is recorded; anything else is a parse error. The 16,384-character slice stays as a secondary bound |
| 4 | P1-4: the size estimator undercounted large integers and Decimals (M1) | `_fits` charges an integer by its digit count (`int.bit_length`) and a Decimal by the digits its memory holds (`sys.getsizeof`), without converting either. A large aggregate is therefore streamed member by member |
| 5 | P1-5: below depth 16, `_canonical_iter` serialized a whole subtree unchecked (M1) | The size check continues at every depth. Past `_MAX_STREAM_DEPTH` (64), a container too large for one call is refused. `_plain_json`'s fallback text is built whole only when the value is bounded; otherwise it uses a bounded repr |
| 6 | P1-6: symbol normalization stripped and upper-cased a whole text before cutting it (M1) | `_row_symbol` uses the bounded `_symbol_text`. `limit_attempt`, `mark_ambiguous` and `discard_symbol` use `_symbol_form`, the same bounded path |

Claude's `tests/test_v6_receipt_1e8aa660_regressions.py` adds unit checks for the diagnostic boundary, the complete-object rule and the shared allocation.

No merge, deployment or activation follows from this revision.

## 37. Revision after ChatGPT's review of `f0efb2b5` (HOLD, six P1 findings), under ZQ-26

ChatGPT's regression file for this review (`test_v6_receipt_review_f0efb2b5.py`, 38 tests) could not be transferred unchanged: the browser link withheld one of its parts. Part of the review text was withheld too. The file is therefore not in the repository. Its transferable cases (20) pass locally on this head, and 18 of them failed on `f0efb2b5`. Claude's `tests/test_v6_receipt_f0efb2b5_regressions.py` (13 tests) covers the findings independently, and ChatGPT is asked to run its own file on this head.

| # | Finding (ZQ-26 class) | Change |
|---|---|---|
| 1 | P1-1: a copied score held as a float subclass kept its built-in encoding while the route ranks by `float(x)` (C) | `encode_value` reports a scalar subclass (text, float or int, other than NumPy's `float64`) as an issue outside a capture too. A row carrying one gets an incomplete content digest and is never matched |
| 2 | P1-2: provider diagnostics | `_settlement_strict` makes a diagnostic at the very start of `scoring_errors` (the engine's own) strict: one that cannot be decoded within the bounds, or that passes the shared allocation, refuses the receipt. After a `"; "` separator the marker may sit inside a provider's error text the scorer joined in. Such a diagnostic is a parse error when it cannot be decoded within the bounds, and it is never decoded or charged past the shared allocation. A valid receipt is never lost to it |
| 3 | P1-3: integer subclasses, large integer keys and forced streamed mappings exceeded M1 | `_scalar_cost` charges integer subclasses by their digits. `_fits` charges an integer key by its digits. `_key_name` names an integer key longer than 1,024 bits by the SHA-256 of its bytes, never by its decimal text, so it is still one name per value |
| 4 | P1-4: a large status or request ID was serialized whole (M1) | `_selection` checks each field in parts against the receipt budget (`_plain_json` with a budget) |
| 5 | P1-5: a large scorer output patch was serialized whole in `scoring_proof` (M1) | The proof computes its output digest in parts (`_digest_and_bytes`) and keeps the bytes only when one evidence record (`MAX_RECORD_RAW_BYTES`) can hold them. A larger output sets `patch_error: oversize`, and `proof_complete` refuses it |
| 6 | P1-6: nested mappings each held a sorted name list in `_canonical_iter` (M1) | The sorted name lists of a mapping and of every mapping enclosing it share one `MAX_STREAMED_KEYS` budget. Past it, or past `_MAX_STREAM_DEPTH`, `_canonical_iter` raises `_CanonicalLimit`, which a budgeted receipt field turns into `ReceiptOversize` |

One older assertion follows from P1-1. `82222ff9::check_published` is shared by `06614afe`, `628e5530` and `7ba1f226`. It now expects a row holding a scalar subclass never to be matched, whatever its published projection. ChatGPT approved the change in its review of `caf50a65`. Only `7ba1f226::test_member_unit[set-str|set-int|set-float]` changes outcome; all 359 cases of the five files pass.

No merge, deployment or activation follows from this revision.

## 38. Revision after ChatGPT's review of `caf50a65` (HOLD, seven P1 findings), under ZQ-26

ChatGPT ran its `f0efb2b5` file unchanged on `caf50a65` (38 passed) and approved the assertion change of section 37. Its regression file for this review (`test_v6_receipt_review_caf50a65.py`, 43 tests) could not be transferred unchanged: the browser link withheld parts of it. It is therefore not in the repository. Its fully visible cases pass locally on this head. Claude's `tests/test_v6_receipt_caf50a65_regressions.py` (15 tests; 14 fail on `caf50a65`) covers the findings independently, and ChatGPT is asked to run its own file.

| # | Finding (ZQ-26 class) | Change |
|---|---|---|
| 1 | P1-1: a decoded diagnostic with an escaped lone surrogate or deep nesting broke HTTP serialization (an escaping exception) | `_response_safe` keeps a decoded diagnostic only when every text encodes as UTF-8, its nesting is at most 16, and its values are JSON's own types. Otherwise the diagnostic is a parse error |
| 2 | P1-2: a provider message containing `"; scoring_settlement:"` with valid JSON was projected and could cost a valid receipt | A diagnostic is projected only from the very start of `scoring_errors`, where only the engine writes. Text after any separator could be a provider's, so it is never decoded or charged, and its raw text stays in the published `scoring_errors`. A diagnostic the engine appended after earlier errors is therefore not projected; this is an optional disclosure, not evidence |
| 3 | P1-3: `isinstance` in finalization read a scalar subclass's `__class__`, which could change a published score (C) | `_canonical_iter`, `_parse_settlement` and `_warning_parts` dispatch on actual types (`type()`, `_subtype` through the type's own MRO). `canonical_bytes` enters the JSON encoder directly (`iterencode`). This is byte-identical to `json.dumps`, but skips `JSONEncoder.encode`'s top-level `isinstance` |
| 4 | P1-4: a NumPy integer subclass declaring `__module__ = "numpy"` had its `.item()` run during collection (C) | `_numpy_scalar_type` recognizes NumPy scalars by identity against NumPy's own scalar types (`sctypeDict`). The value is converted with `numpy.generic.item`, NumPy's own method |
| 5 | P1-5: integer key names and integer-subclass conversion allocated whole values (M1) | `_key_name` names an integer key over 128 bits by its bit length and built-in hash, never by text or bytes. A mapping with such a key is never replayable or matched, so the name only has to be short. `_builtin_scalar` never copies an integer subclass over 65,536 bits |
| 6 | P1-6: text-subclass keys were not charged, and a large mapping with keys that are not exact text was serialized whole (M1) | `_fits` charges text-subclass keys by their length. `_canonical_iter` refuses (`_CanonicalLimit`) a mapping too large for one call whose keys are not all exact text |
| 7 | P1-7: the size-decision memo was unbounded across envelope aliases (M1) | The memo keeps at most 4,096 decisions; past that, decisions are recomputed rather than kept |

Two of Claude's earlier unit tests now encode the tightened rules: a diagnostic after a separator is never projected, and large integer keys get bounded names.

No merge, deployment or activation follows from this revision.

## 39. Revision after ChatGPT's review of `ec022a72` (HOLD, five P1 findings), under ZQ-26

ChatGPT ran its `caf50a65` file unchanged on `ec022a72` (43 passed). It approved the start-only diagnostic projection and the two earlier unit-test adjustments; settlement evidence is recorded independently of the projection. Locally, M1 passed on `ec022a72` (20 min). Its regression file for this review was transferred unchanged and is added as `tests/test_v6_receipt_review_ec022a72.py` (SHA-256 `7fda929f…8b8941`, 20 tests). On `ec022a72`, 9 of the 20 cases failed; all 20 pass on this head. Each fix was written independently.

| # | Finding (ZQ-26 class) | Change |
|---|---|---|
| 1 | P1-1: classification called `str()`, truth testing and `isinstance` on application values, which could change a published score (C) | `_short_name` reads a provider or dispatch name as exact text found in place (at most 64 characters, stripped without copying) or as a built-in scalar's text. Any other value names nothing and is never converted or truth-tested. A blank overall score is detected on actual text types by an in-place search |
| 2 | P1-2: sorting a small mapping with text-subclass keys ran an overridden comparison (C) | `_fits` reports any mapping of more than one entry with a key that is not exact text as not small. `_canonical_iter` then refuses it (`_CanonicalLimit`) instead of sorting, so application keys are never compared |
| 3 | P1-3: padded provider text, a provider list and padded score text were stripped or converted whole (M1) | Covered by `_short_name` and the in-place blank check |
| 4 | P1-4: NumPy `bytes_` and `void` were converted whole by `numpy.generic.item` (M1) | Only NumPy's numeric and boolean scalar types are converted; variable-length NumPy types never are |
| 5 | P1-5: converted key names of nested mappings were not counted together (M1) | Both encoders (`encode_value` and `_encoded_mapping_iter`) charge every mapping's converted key names to one `MAX_KEY_CONVERSIONS` allowance shared with the enclosing mappings |

No merge, deployment or activation follows from this revision.

## 40. Revision after ChatGPT's review of `984c5245` (HOLD, three P1 findings), under ZQ-26

ChatGPT found no other issue on `984c5245`. Its regression file for this review was transferred unchanged and is added as `tests/test_v6_receipt_review_984c5245.py` (SHA-256 `be9ce46d…3374e1`, 24 tests). On `984c5245`, 9 of the 24 cases failed; all 24 pass on this head. Claude's `tests/test_v6_receipt_984c5245_regressions.py` (15 tests; 14 fail on `984c5245`) covers the same findings independently. Each fix was written independently.

| # | Finding (ZQ-26 class) | Change |
|---|---|---|
| 1 | P1-1: a fallback dispatch or provider given as a text subclass named nothing, so a fallback row could verify (false verification, C) | `_short_name` reads any text, a subclass included, through `str`'s own operations only (the in-place search, base slicing and `str.rstrip` on the exact copy of at most 65 characters), so a subclass keeps its exact text and none of its methods runs. Any value that is neither text nor a built-in scalar is unsupported: classification refuses the row (`fallback_row`) rather than convert or compare it |
| 2 | P1-2: choosing the admissible candidate compared the published dispatch with `==`, which ran application code (C) | `_exact_name` reads dispatch and best source as exact text (at most 64 characters; anything else is a name no candidate has). Event candidate labels are matched only when both sides are exact text |
| 3 | P1-3: the legacy alias checks compared lists with `!=`, recursively running application comparisons, and keys went through `str()` (C) | Aliases are compared by identity (the same list, or the same objects in order), else by canonical streamed digests; content the digest refuses is a mismatch. Envelope keys must be exact text, or the envelope is inconsistent (`keys`). Row projection reads an exact `dict` in one pass and matches only exact-text keys, so no application key is hashed or compared; any other row type is inconsistent |

No merge, deployment or activation follows from this revision.

## 41. Revision after ChatGPT's review of `e39159f6` (HOLD, four P1 findings), under ZQ-26

ChatGPT found the three findings of section 40 resolved and ran Claude's companion file (15 passed). Locally, M1 passed on `e39159f6` (20 min). Its regression file for this review was transferred unchanged and is added as `tests/test_v6_receipt_review_e39159f6.py` (SHA-256 `88041ea5…66f402b`, 33 tests). On `e39159f6`, 15 of the 33 cases failed; all 33 pass on this head. Claude's `tests/test_v6_receipt_e39159f6_regressions.py` (14 tests; 12 fail on `e39159f6`) covers the metadata findings independently, and `tests/test_v6_receipt_984c5245_regressions.py` now also covers structured provider and dispatch values. Each fix was written independently.

| # | Finding (ZQ-26 class) | Change |
|---|---|---|
| 1 | P1-1: a provider given as structured information of exact built-in types (`{"name": "eodhd"}`) was refused, so a valid row lost verification (A) | `_names_fallback` decides whether a provider or dispatch value names a fixed fallback: text (subclasses read through `str`'s own operations) by its exact text; built-in scalars and NumPy's own numeric scalars name none and are never converted; exact `dict`, `list` and `tuple` values name a fallback when any text in them, key or value, does, read in one bounded pass (256 keys and values, 4 levels). Only an explicit fallback label, or a value that cannot be read safely (an application object, bytes, a set, a Decimal, or past the bounds), makes a row `fallback_row`. (Correction, section 42: the published provider value is covered by the row-content checks and the output digests, not by `IDENTITY_FIELDS`, which holds only `current_price`; the bounds were replaced in section 42.) |
| 2 | P1-2: upstream receipt fields were included in the output digest and then replaced, so the new receipt disagreed with delivery; the status-only path kept an upstream `producer_receipt` (false refusal, contract) | `finish` takes a copy of the envelope whose meta has both reserved fields removed (`_meta_target`), builds the receipt on that copy (its output digest covers exactly what `strip_receipt` reconstructs) and attaches the producer's own fields to the same copy. `with_status` removes both reserved fields before adding the status. `strip_receipt` removes only exact-text reserved keys |
| 3 | P1-3: attaching the status to a meta with an application text-subclass key ran application equality and changed a score (C) | Receipt metadata is attached only to an exact `dict` envelope whose meta is absent, None or an exact `dict`, both keyed only by built-in scalars (`str`, `int`, `float`, `bool`, None), decided in one pass over the keys by type. Any other response is delivered unchanged, with neither status nor receipt (B): no application hash or `==` runs on any path |
| 4 | P1-4: the unconditional metadata copy scaled with upstream metadata size (M1) | The envelope and its meta are copied only when each has at most `MAX_META_ENTRIES` (4096) entries; a larger one is delivered unchanged, on the refusal paths too. Deciding reads the keys in place and copies nothing |

No merge, deployment or activation follows from this revision.

## 42. Revision after ChatGPT's review of `d1622a2c` (HOLD, two P1 findings), under ZQ-26

ChatGPT found the metadata equality and memory findings resolved and ruled that omitting `producer_receipt_status` is acceptable when attachment genuinely cannot be performed safely within M1, provided neither upstream reserved field survives; missing diagnostic detail alone is non-blocking under B, but a size threshold does not exempt otherwise valid built-in inputs from A. Locally, M1 passed on `d1622a2c` (20 min). Its regression file for this review was transferred unchanged and is added as `tests/test_v6_receipt_review_d1622a2c.py` (SHA-256 `d54a7fc0…1212f29d2`, 37 tests). On `d1622a2c`, 16 of the 37 cases failed; all 37 pass on this head. Claude's `tests/test_v6_receipt_e39159f6_regressions.py` is rewritten for the in-place design (17 tests; 8 fail on `d1622a2c`). Each fix was written independently.

| # | Finding (ZQ-26 class) | Change |
|---|---|---|
| 1 | P1-1: the structured-provider scan bounds (4 levels, 256 items) refused valid evidence (A) | The bounds are the scorer capture's own limits, since the published row is the scorer's input record: at most `MAX_ENCODE_DEPTH` nested containers and at most `MAX_RECORD_RAW_BYTES` keys and values (each costs at least one byte of a kept record). A value past them could not be held by a kept evidence record, so no row carrying it can verify anyway. The traversal is iterative (no recursion) and still bounded; explicit fallback labels remain refused |
| 2 | P1-2: the 4,096-entry attachment threshold refused valid responses (A), and on refusal paths upstream reserved fields survived (stale metadata) | No threshold and no copy: the producer's fields are attached in place to the response's own meta (the route builds a fresh envelope and meta for every response; only an opted-in response reaches `finish` or `with_status`). `_prepare_meta` removes both upstream reserved fields in place before the output digest is taken, when every key of the envelope and of its meta is plain: an exact scalar, or a `str`/`int`/`float` subclass none of whose own classes defines `__eq__` or `__ne__` (so a lookup, insertion or removal of the receipt's exact text keys compares only through built-in comparisons). A meta that is not editable that way but carries a reserved field name (found through `str`'s own comparison over the dict's own iteration) is replaced by a new meta holding only `producer_receipt_status: failed:metadata`, so a stale field is never delivered. Anything else is delivered exactly as it is, with neither status nor receipt (approved under B). The response without the opt-in is never touched |

One fixture change needs ChatGPT's approval: `test_i9_m3_the_receipt_adds_at_most_512_kib_of_served_bytes` measures the legacy response's served bytes before `finish`, since `finish` now attaches in place (the measurement is unchanged).

No merge, deployment or activation follows from this revision.

## 43. Revision after ChatGPT's review of `ee0da683` (HOLD, three P1 findings), under ZQ-26

ChatGPT approved the fixture change of section 42 (it measured 278,136 added bytes, and stripping the receipt restored the original response byte for byte) and kept its ruling on a missing status: it does not authorize deleting business metadata or keeping upstream receipt fields. Locally, M1 passed on `ee0da683` (20 min). Its regression file for this review was transferred unchanged and is added as `tests/test_v6_receipt_review_ee0da683.py` (SHA-256 `0d861e32…3ab036048`, 54 tests). On `ee0da683`, 20 of the 54 cases failed; all 54 pass on this head. Claude's `tests/test_v6_receipt_e39159f6_regressions.py` is revised (19 tests; 8 fail on `ee0da683`). Each fix was written independently.

| # | Finding (ZQ-26 class) | Change |
|---|---|---|
| 1 | P1-1: the scorer capture's 16-level limit was applied to `meta.dispatch`, which is selection metadata, so a valid nested dispatch lost verification (A) | `_names_fallback` takes its limits from where the value comes from. A provider keeps the scorer capture's limits. A dispatch is read within the selection's: at most `MAX_RECEIPT_BYTES` keys and values (each costs at least one canonical byte of the receipt) and the serializer's own nesting (the interpreter's recursion limit, enforced by the canonical JSON encoder). Classification reads the dispatch value only when the selection carries it exactly (the same object); when the selection fell back to text, the dispatch is unreadable and the row is refused, so a fallback label can never be hidden behind a serialization fallback |
| 2 | P1-2: sanitization replaced the whole meta when a key had its own comparison (business metadata lost), and a reserved key with its own hash survived `dict.pop` (stale field delivered) (C) | Every key that carries a reserved field name, whatever its type, is found by `str`'s own comparison over the dict's own iteration and removed through `dict.pop` with that key object; it is the only key whose own methods can be involved, and only because it impersonates a receipt field. Unrelated metadata is never removed or replaced. The compact path removes them from the legacy envelope too, before its pre-compaction digest and cut. The producer's fields are then inserted only when every remaining key compares with them through built-in comparisons: an exact scalar, tuple or frozenset; a `str`/`int`/`float` subclass without its own `__eq__`/`__ne__`; or one with its own comparison but its base's hash, when that hash differs from the receipt keys' (`_compare_safe`). Otherwise the response carries neither status nor receipt. `strip_receipt` removes reserved names of any text type |
| 3 | P1-3: inserting into a full dict table allocated a replacement table (15.4 MB at 349,525 entries) (M1) | An insertion is made only when CPython's worst-case growth for the meta's size (`_growth_bytes`: a power of two of at least 3 x the entries, two thirds of it entries of 16 or 24 bytes, plus its index) is at most `MAX_META_GROWTH_BYTES`, 4 MiB, half of M1 (the other half holds the receipt and the digest's sorted names). Measured growth: 3.84 MB at 87,381 entries, 7.69 MB at 174,762 and 15.38 MB at 349,525, so text-keyed metadata of up to 87,380 entries is attached; larger metadata, which a single insertion could not grow within that allowance, keeps its fields without status or receipt, its reserved fields removed |

No merge, deployment or activation follows from this revision.

## 44. Revision after ChatGPT's review of `5afa9ae6` (HOLD, two P1 findings), under ZQ-26

ChatGPT found the dispatch finding resolved (14 more dispatch checks passed). Locally, M1 passed on `5afa9ae6` (20 min). Its regression file for this review was transferred unchanged and is added as `tests/test_v6_receipt_review_5afa9ae6.py` (SHA-256 `25ec16e7…2b010f1489`, 54 tests). On `5afa9ae6`, 28 of the 54 cases failed; all 54 pass on this head. Claude's `tests/test_v6_receipt_e39159f6_regressions.py` is revised (31 tests; 17 fail on `5afa9ae6`); its assertion that accepted the reserved key's own hash call is replaced by one that no such call is made. Each fix was written independently.

| # | Finding (ZQ-26 class) | Change |
|---|---|---|
| 1 | P1-1: removing a reserved key with `dict.pop` could run that key's `__hash__` and another key's `__eq__` and change a published diagnostic; a reserved key whose hash failed after projection survived (C) | Reserved names are filtered in the opted-in projection itself. `routes/analysis_sheet_rows.py::_payload_envelope` builds the meta block as before and, when the request's projection scope is open (`begin_projection`, opened by the route for every authenticated opted-in request, ready or not), passes it through `producer_receipt.without_reserved`: the block itself when no key carries a reserved name (text compared through `str`'s own operations over the dict's own iteration), else a new dict of the other entries in order. The reserved key is never hashed, compared or converted; the other keys are inserted as `_json_safe` inserts them on every path. The legacy path is unchanged. `finish` and `with_status` no longer remove anything with `dict.pop`; a meta that still carries a reserved name (one not built by the projection) is rebuilt without it only when every other key can be re-inserted with built-in operations and the copy fits the growth allowance, otherwise it is left exactly as it is, with neither status nor receipt |
| 2 | P1-2: the worst-case growth estimate refused fresh metadata that had room for both fields (A) | The route notes each meta it builds by insertion only (the `_json_safe` envelope meta and the compact copy; `note_fresh_meta`, held only while the projection scope is open). For such a meta `_free_slots` reads the table from the dict's own size (CPython's layout: an 80-byte object and keys header, a 1, 2 or 4-byte index per slot, two thirds of the slots as 16 or 24-byte entries) and, with no entry ever removed, its free room; when the two fields fit, nothing is allocated and they are attached at any size. Any other meta, whose allocation history is unknown, keeps the 4 MiB worst-case guard, which also applies to a fresh meta whose table is full |

No merge, deployment or activation follows from this revision.

## 45. Revision after ChatGPT's review of `3eeaccb7` (HOLD, four P1 findings), under ZQ-26

ChatGPT found the earlier cases resolved and four new findings in the projection of section 44. Locally, M1 passed on `3eeaccb7` (20 min). Its regression file for this review was transferred unchanged and is added as `tests/test_v6_receipt_review_3eeaccb7.py` (SHA-256 `3d218e2f…e9a46126`, 45 tests). On `3eeaccb7`, 30 of the 45 cases failed; all 45 pass on this head. Claude's `tests/test_v6_receipt_e39159f6_regressions.py` is revised (33 tests). Each fix was written independently.

| # | Finding (ZQ-26 class) | Change |
|---|---|---|
| 1 | P1-1: filtering raw keys in an intermediate dict rehashed unrelated application keys (a published diagnostic changed), and raw key text disagreed with the published name in both directions (C) | The filter is part of the meta's own JSON projection. For an opted-in request `_payload_envelope` projects the envelope without its meta through `_json_safe`, then projects the meta in the same single pass `_json_safe` makes (one `str()` per key, the value projected, the published key inserted, in order) and leaves out an entry whose published key text names a reserved field (`producer_receipt.reserved_name`, `str`'s own comparison). No raw key is re-inserted anywhere, so no application hash runs that the legacy projection does not run; a legacy request takes exactly the previous path. `without_reserved` is removed |
| 2 | P1-2: that intermediate copy reached 11.5 MB at 175,000 entries (M1) | Gone with item 1: the projected meta is the only meta dict built, as on the legacy path |
| 3 | P1-3: a task that inherited the request's context kept the projection list and the response meta (9.5 MB) and filtered later headerless requests (C) | The scope is a small state object: its owning task, an open flag and only the latest meta noted. `projecting()` is true only in the owning task while the scope is open. `end_projection` closes it and drops the meta before resetting the context, so an inheriting task holds nothing and never filters |
| 4 | P1-4: at exactly 87,381 entries a fresh meta was refused because the growth tier was computed from `len + 1` (A) | For a fresh meta with a known table the tier is computed from `len + free` (the entries when its room runs out); a meta of unknown history keeps `len + 1` |

No merge, deployment or activation follows from this revision.

## 46. Revision after ChatGPT's review of `cf6c2f43` (HOLD, three P1 and two non-blocking findings), under ZQ-26

ChatGPT found the intermediate copy and the first-insertion tier resolved (16 more capacity checks passed). Locally, M1 passed on `cf6c2f43` (20 min). Its regression file for this review was transferred unchanged and is added as `tests/test_v6_receipt_review_cf6c2f43.py` (SHA-256 `52ca160e…877a68fd7`, 54 tests). On `cf6c2f43`, 28 of the 54 cases failed; all 54 pass on this head. Claude's `tests/test_v6_receipt_e39159f6_regressions.py` has 34 tests (1 fails on `cf6c2f43`). Each fix was written independently.

| # | Finding (ZQ-26 class) | Change |
|---|---|---|
| 1 | P1-1: skipping a reserved entry skipped the value conversion and key insertion the legacy projection performs, so a shared diagnostic or a key's own hash observed a different sequence (C) | Every entry goes through the legacy steps in the legacy order: one `str()` of the key, the value projected with `_json_safe`, the published key inserted. An entry whose published key names a reserved field is inserted into a withheld dict, discarded after the loop, instead of the delivered meta |
| 2 | P1-2: the per-key receipt helper call could raise and escape receipt isolation (C, I7) | No receipt helper runs per key: the two reserved names are compared locally with `str.__eq__` on the published text (`reserved_name` is removed). The scope check and the fresh-meta note stay guarded |
| 3 | P1-3: a closed scope still referenced its owner task, whose result kept a response alive (C, M1) | `end_projection` clears the owner as well as the meta before resetting the context |
| 4 | Non-blocking: `with_status` required room for two fields | `_prepare_meta` takes the names to make room for; `with_status` asks for the status alone, `finish` for both |
| 5 | Non-blocking: `_current_task` was defined twice | The second definition is removed |

No merge, deployment or activation follows from this revision.

## 47. Revision after ChatGPT's review of `175e9c1f` (HOLD, one P1 finding), under ZQ-26

ChatGPT found the per-key helper, owner retention, one-field room and duplicate definition resolved. Locally, M1 passed on `175e9c1f` (20 min). Its regression file for this review was transferred unchanged and is added as `tests/test_v6_receipt_review_175e9c1f.py` (SHA-256 `2ff0d846…212388e5`, 48 tests). On `175e9c1f`, 32 of the 48 cases failed; all 48 pass on this head. The fix was written independently.

| # | Finding (ZQ-26 class) | Change |
|---|---|---|
| 1 | P1-1: splitting entries between a delivered and a withheld dict changed which keys Python compared and merged during insertion, so a published value differed (C) | The meta is projected exactly as the legacy request projects it, into one dict (one `str()` per key, the value projected, the published key inserted, in order), so every comparison and merge is the legacy one. Then the entries whose surviving key text names a reserved field are withheld from delivery. Exact-text keys only: `del` with built-in hashing and comparison. Otherwise `producer_receipt.withhold_reserved`: a survivor without its own `__hash__`, `__eq__` or `__ne__` is removed with `dict.pop` when no other key could be compared with it through its own comparison; else the other entries are copied in order into a new dict when all of them re-insert with built-in operations within the growth allowance. A class attribute that is the base's own slot (`__hash__ = str.__hash__`) does not count as its own method. Only when neither holds (a key defining both its own comparison and hash beside a survivor, or a copy past the allowance) are the survivors removed with `dict.pop` anyway, after every value is projected, and the request then carries no verifiable receipt: CPython offers no way to remove an entry from such a dict without a lookup that may compare equal-hash keys through their own methods. A meta from which entries were removed is not treated as fresh |

No merge, deployment or activation follows from this revision.

## 48. Revision after ChatGPT's review of `b574e6be` (HOLD, three P1 findings), under ZQ-26

ChatGPT found the joint-projection finding resolved. Its regression file for this review was transferred unchanged and is added as `tests/test_v6_receipt_review_b574e6be.py` (SHA-256 `8baadec2…35fd1195`, 32 tests); on `b574e6be`, 19 of them failed, and all 32 pass on this head. For the case that cannot be withheld in the dict, ChatGPT accepted an explicit writer and rejected a dict subclass (the framework's HTTP serializer read the subclass as a plain dict and delivered the reserved field).

| # | Finding (ZQ-26 class) | Change |
|---|---|---|
| 1 | P1-1: the unconditional `dict.pop` fallback, and the route's retry of it, could run an application key method after projection; when that raised, a one-row success became an empty emergency response (C) | No lookup, `pop` or `del` is ever made with an application key. `producer_receipt.withhold_reserved(meta)` returns `(meta, removed, verifies)`: with every key exact text, at most two reserved entries are deleted by exact-text lookup; with a text-subclass key, the other entries are copied in order into a new dict whose keys are exact copies of their text (`str.__str__`), when the copies and the table fit `MAX_META_GROWTH_BYTES` and no two kept keys share text. Otherwise the meta is left as it is, the request does not verify, and the route notes the meta (`note_withheld`); the response is then written by `producer_receipt.withheld_chunks` as a streamed JSON body, byte for byte what the framework would write, except that the noted meta (and its compact-shape copy) leaves out every entry whose key text names a reserved field. Keys are written from their own text and values are encoded incrementally (chunks of about 64 KiB) |
| 2 | P1-2: after reserved entries were deleted, the meta was no longer treated as built for the response, so ordinary exact-text metadata of 90,000 to 175,000 entries lost verification (A) | The route notes the meta with the number of entries removed from it (`note_fresh_meta(meta, removed)`); deleted entries keep their slots, so the free capacity is the table's usable entries less (entries + removed). The compact shape's copy is noted with none removed |
| 3 | P1-3: the survivor list and the set of their ids were unbounded (100,000 survivors: 8.8 MB in the helper alone) (C) | One pass over the keys counts reserved entries and charges the copy (each subclass key's own size bounds its exact copy, plus twice the table growth) before anything is allocated; there is no survivor list or id set |

Claude's regressions for this review are in `tests/test_v6_receipt_b574e6be_regressions.py` (22 tests at `7e766228`; extended in section 49): the writer matches the framework's bytes and refuses non-finite numbers as it does; the noted meta, and only it, loses its reserved entries, with no key method called; mixed keys are copied in order, keys sharing text are not merged, and a copy past the allowance is left to the writer with no allocation; over HTTP, both shapes deliver duplicate kept keys exactly as the legacy body does, without the upstream field and without any key method running again.

No merge, deployment or activation follows from this revision.

## 49. Revision after ChatGPT's review of `7e766228` (HOLD, four P1 findings), under ZQ-26

ChatGPT found the three findings of `b574e6be` resolved. Its regression file for this review was transferred unchanged and is added as `tests/test_v6_receipt_review_7e766228.py` (SHA-256 `82165e58…9f42c074`, 71 tests); on `7e766228`, 50 of them failed, and all 71 pass on this head. The parity target is the body FastAPI actually writes for the endpoint typed `Dict[str, Any]`: pydantic's `dump_json` after validation, not `json.dumps`.

| # | Finding (ZQ-26 class) | Change |
|---|---|---|
| 1 | P1-1: the compact shape wrote `response_shape` into the delivered exact-text copy, so a published key whose own comparison matched it (a case-insensitive `RESPONSE_SHAPE`) no longer merged as on the legacy request (C) | When the envelope's meta is delivered as a copy, the projection behind it is recorded (`note_origin`). The compact shape copies that projection, keys as published (`compaction_source`), makes its assignment exactly as the legacy request does, and then withholds the completed compact meta in the same way (`withhold_reserved`; `note_fresh_meta`; `note_withheld` when it cannot). The pre-compaction check keeps reading the envelope as delivered |
| 2 | P1-2: a text-backed Enum member was classified, copied and written by its own characters, while the typed serializer writes its stored value (C) | Keys are classified, copied and written by the text the framework writes (`_key_text`): a text key's own characters, an Enum member's stored value read without application code (`_enum_value`). A key whose text cannot be read that way leaves the meta to the writer. The writer writes Enum values by their stored value. A receipt field is never inserted beside a non-exact text key whose own characters spell it (`_can_insert`) |
| 3 | P1-3: the writer's `JSONEncoder.iterencode` read a number subclass's `__class__` after projection, and the exception escaped the streaming response (C) | The writer dispatches on the object's own type (`type()`, MRO through type's descriptor) and reads values through the built-in types' methods (`int.__index__`, `float.__float__`, `str.__getitem__`, `dict.items`, `list.__iter__`). Scalars and text slices are written by the framework's own serializer (pydantic `TypeAdapter(Any).dump_json`), so numbers, escapes and non-finite floats (null) match the typed endpoint |
| 4 | P1-4: a single long text, key or value, was encoded whole; a 3,000,000-character value or key, or 1,048,576 four-byte characters, peaked at 9 to 12.6 MB (C) | Text is written in slices of 8,192 characters, keys and values alike at every depth, with the quotation marks written once; the output buffer is bounded in bytes (chunks of about 64 KiB) |

Claude's regressions in `tests/test_v6_receipt_b574e6be_regressions.py` now compare the writer with the typed endpoint's body (an actual FastAPI endpoint and `TypeAdapter(Dict[str, Any])`), including Enum and subclass keys and values, non-finite floats and non-text keys; check that types are read without `__class__`, that long text keys and values (escaped and four-byte included) stay under 1 MiB of peak memory, that Enum keys are classified and copied by their stored value, that an unreadable Enum key leaves the meta to the writer, and that a receipt field is not inserted beside a look-alike key.

No merge, deployment or activation follows from this revision.

## 50. Revision after ChatGPT's review of `6b6a5ba8` (HOLD, five P1 findings), under ZQ-26

ChatGPT found the compact assignment and the `__class__` findings resolved, Enum serialization partly resolved and long text resolved. Its regression file for this review was transferred unchanged and is added as `tests/test_v6_receipt_review_6b6a5ba8.py` (SHA-256 `fed43873…26deacb0`, 54 tests); on `6b6a5ba8`, 43 of them failed, and all 54 pass on this head. The rule throughout: the typed serializer (pydantic `dump_json` under `Any`, as FastAPI writes the `Dict[str, Any]` body) decides what a key and a value are written as; the receipt code only decides which entries are left out, and never writes a value its own way.

| # | Finding (ZQ-26 class) | Change |
|---|---|---|
| 1 | P1-1: an Enum member's public value (a redefined `value`, a date or bytes stored value, an Enum within an Enum) could differ from what the copy and the writer wrote, so a key changed, an ordinary field disappeared or an upstream reserved field survived (C) | `_key_written` gives the key as the serializer writes it. Exact text as it is. A text subclass by its own characters, since the serializer reads no hook for a key (checked: a class `__pydantic_serializer__` does not change a key). True/False/None as true/false/None. An int by its digits. A plain Enum member (no class of its own redefines `value` or a serializer hook) by what its stored value writes, read without application code. Any other key by the serializer itself (`dump_json` of the key, a JSON string literal used as written). Classification, the bounded copy and the writer all use it |
| 2 | P1-2: the writer converted number and text subclasses to their built-in values, bypassing their serializer hooks (a price rounded to two decimals) (C) | The writer writes every value the serializer handles itself by calling the serializer (hooks, numbers, dates and Enum members with a redefined `value` included). It walks only built-in containers and writes text, bytes and plain Enum members over them in slices, and only when neither a class nor the object has a serializer hook. The object's own attributes are read with `object.__getattribute__` once no class defines the name, so no instance dict is created |
| 3 | P1-3: container depth was mixed with Enum expansion (70 nested lists changed `OPEN` to `open`), and a comparison sentinel for a long Enum value reached the serializer and raised mid-stream (C) | Container depth no longer matters. Enum expansion has its own limit (8 members deep), past which the member is handed to the serializer. The writer never uses `_builtin_scalar` or its sentinel |
| 4 | P1-4: the envelope's copy and the compact shape's copy were charged separately, and generated key text (numeric Enum values) escaped the charge (9.2 MB) (C) | One allowance per request (`MAX_META_GROWTH_BYTES`, kept in the projection scope) covers every metadata copy (`_spend`). Each kept key's written text is charged before the copy (`_copy_charge`), generated text included. Text that is only being classified is released key by key |
| 5 | P1-5: bytes behind a text-backed Enum (4,000,000 bytes) were serialized whole (12.0 MB) (C) | Bytes are decoded incrementally as UTF-8 (an incremental decoder over 8,192-byte slices, so characters are never split) and escaped slice by slice. Invalid UTF-8 is handed to the serializer, which refuses it exactly as the legacy response does |

Claude's regressions (`tests/test_v6_receipt_b574e6be_regressions.py`, 39 tests) add checks that:
- a value's class or instance serializer hook is honored;
- a text key with a hook is still written by its characters;
- Enum members expand at any container depth, a long one included;
- bytes are written in slices, and invalid UTF-8 is refused as the serializer refuses it;
- two copies in one request share one allowance;
- classifying keys creates no instance dict.

No merge, deployment or activation follows from this revision.

## 51. Design ruling v4 after ChatGPT's review of `ee3302d7`, and its implementation

At `ee3302d7`, ChatGPT reported five more P1 findings. All of them were in the path that rewrote the response itself when reserved entries could not be removed inside the dict (the writer), or in the Enum-key copy: key versus value semantics, serializer context and aliases, the event loop, dynamic attributes and repeated reads. The four rounds from `b574e6be` had produced 17 such findings. Claude proposed removing that path. ChatGPT ruled: **ACCEPT V4 WITH POSITIVE ISSUANCE. ASSERTION EDITS AUTHORIZED AS LIMITED.**

### 51.1 The design

1. **Every key is exact text.** At most two reserved entries are deleted in place, and the capacity stays known from the removed count. The receipt can verify.
2. **Every non-exact key is a text subclass that is not an Enum member.** The framework writes such keys by their own characters, read here through `str.__eq__`. The kept entries are copied in order, with exact keys, when the copy fits the request's single allowance (`_spend`) and no two kept keys share their text. The receipt can verify.
3. **Anything else.** This covers an Enum member or any other key, a copy past the allowance, and kept keys that share text. The request **declines, finally** (`note_declined`):
   - No receipt is built.
   - `finish`, `with_status`, `_prepare_meta`, `check_before_compaction` and the compact shape's withholding are all bypassed.
   - No key or value method is called by receipt code. An Enum key is never evaluated.
   - The response is delivered by the framework exactly as the legacy request delivers it, upstream reserved entries included.

The writer (`withheld_chunks` and its helpers) and the Enum-key classification are removed. `_prepare_meta` refuses a meta that holds a key the framework may write as a reserved name (`_unclassified_keys`).

**Positive issuance.** Every authenticated opted-in response carries exactly one `X-TFB-Producer-Receipt-Status` header. The route sets it through FastAPI's own `Response` parameter, so the typed body is delivered unchanged. Its value is one of:
- `issued`: a receipt is attached;
- `declined:meta`;
- the reason attached instead of a receipt, for example `disabled`, `oversize` or `failed:<class>`.

The value is one token, sanitized by `header_value`. A response without the opt-in carries no such header.

**Amended invariant (ChatGPT's wording).** Upstream reserved fields are removed whenever safely possible. When their removal would require application behavior or exceed the receipt's resource allowance, the producer preserves legacy delivery, explicitly declines issuance and attaches no producer metadata. Consumers recognize a receipt only following explicit producer issuance and successful verification.

**Registered consumer rule.** This is recorded in the design document, section 3, and PR2 must enforce it before accepting any receipt. A receipt is recognized only when all of the following hold:
- exactly one header reading `issued`;
- a verified signature;
- a matching request and context;
- replay checks;
- verification of the delivered-response digest;
- the existing qualification rules.

Other cases:
- `declined:meta`: reject the receipt and ignore both reserved meta fields.
- Any other reason: reject the receipt.
- A missing, malformed, duplicated or conflicting header on an opted-in response: invalid, so reject the receipt.

The secret-disclosure prohibition is unchanged.

### 51.2 Regression files and the authorized edits

ChatGPT's file for `ee3302d7` was transferred unchanged (SHA-256 `849cc15d…05759a962`, 54 tests) and then edited as authorized. Each edit is marked `v4 (edit authorized by ChatGPT's ZQ-26 ruling of 21 Dec 2026)` in the file. The unedited `7e766228` and `6b6a5ba8` files are in the history as committed at `ee3302d7`. The unedited `ee3302d7` file is identified by the SHA-256 above, and ChatGPT holds it.

| File | Edits |
|---|---|
| `test_v6_receipt_review_b574e6be.py` | None; all 32 pass unchanged |
| `test_v6_receipt_review_7e766228.py` | `test_delivered_meta`: for the declined kinds (`key`, `stream_key`, `value`, `int`, `float`, `str`), the upstream field is delivered as on the legacy reply, the other reserved name is absent, and the opted-in replies carry exactly one `declined:meta` header. The kinds `plain` and `fold` keep their assertions. `test_single_text_peak`: the writer's direct memory test becomes the same seven inputs measured through the route (opted-in peak less the legacy peak, at most 8 MiB) |
| `test_v6_receipt_review_6b6a5ba8.py` | `test_wire`: every kind declines. Key expectations are legacy parity. The status headers are `[]`, `declined:meta` and `declined:meta`. Neither reserved field differs from the legacy reply. The quote, state, price, depth and memory controls are unchanged. `test_writer_peak`: measured through the route; its `withhold_reserved` assertion is kept |
| `test_v6_receipt_review_ee3302d7.py` | `test_key`: legacy parity of the published names, exactly one `declined:meta` header, and the upstream status kept with no producer receipt. `test_stream_peak`: measured through the route. `test_published_name` and `test_key_peak` are unchanged |

Claude's `tests/test_v6_receipt_b574e6be_regressions.py` (27 tests) replaces the writer tests with tests for v4:
- withholding in place and by copy, and declining on shared text, past the allowance and for an Enum key, without reading its value;
- the shared allowance, and that no instance dict is created;
- `_prepare_meta` refusing an Enum key;
- the final, scoped decline;
- header sanitizing;
- over HTTP, a declined reply equal to the legacy reply (raw pairs, duplicates included) with one `declined:meta` header and no key method run again;
- `issued` with a receipt, a refusal reason equal to the attached status, and no header without the opt-in.

No merge, deployment or activation follows from this revision.

## 52. Revision after ChatGPT's review of `9d46cd77` (HOLD, one P1 finding), under ZQ-26 v4

ChatGPT found all five findings of `ee3302d7` resolved. It found the writer's removal correct, positive issuance working on GET and POST, the PR2 consumer rule registered correctly, and the authorized edits within scope. Its regression file for this review was transferred unchanged and is added as `tests/test_v6_receipt_review_9d46cd77.py` (SHA-256 `ff1d9ba5…0bbc82b2c`, 48 tests); on `9d46cd77`, 36 of them failed, and all 48 pass on this head.

| # | Finding (ZQ-26 class) | Change |
|---|---|---|
| 1 | P1-1: a meta with no upstream reserved field returned before the mixed-key branches, so text-subclass keys were never normalized or declined. A case-insensitive key spelling `PRODUCER_RECEIPT_STATUS`, whose class's hash was restored during projection, was then overwritten by the status insertion through the application's equality (C) | ChatGPT's one-line correction: the early return applies only when every key is exact text (`if exact and reserved == 0`). Every mixed-key meta goes through the bounded exact-text copy or declines |

The approved adjustment of Claude's regression `test_without_reserved_entries_nothing_changes` (now `..._text_subclass_keys_are_still_copied`) asserts the normalized copy instead of identity. The nonblocking P3 is applied to `ee3302d7::test_key`: the `or kind == "reserved"` exception is parenthesized, so the upstream status check stays mandatory.

The nonblocking P2 observations are answered by documentation:
- **The header guarantee** covers every response the opted-in route returns. An HTTP error the route raises before an envelope exists (a 409 route-coherence refusal, the 401 for a missing credential) carries no status header and no receipt. Under the registered consumer rule, such a response is not a receipt in any case: it is not a 200 sheet envelope and has no `issued` header.
- **The late capacity refusal.** `finish` can find an exact-text meta at the table's capacity boundary (174,762 entries) after the upstream reserved fields were already removed. It then declines (`declined:meta`): the response carries neither the upstream fields, which were removed safely, nor a producer field. The consumer ignores both reserved fields under `declined:meta`, so the outcome is the same as an earlier decline, with less upstream data delivered.

No merge, deployment or activation follows from this revision.

## 53. Follow-up after the merge: the output section digests each base list once

On 21 Dec 2026 the CI run 50919209643 failed test T2 (receipt build, canonical form and signature: p95 at most 60 ms). The 24th of 25 samples took 61.8 ms, with all 25 near 60 ms. The other run of the same commit passed. The registered budget is unchanged, and the test was neither re-run until it passed nor loosened: the build had more work than it needs.

| # | Repeated work | Change |
|---|---|---|
| 1 | `_legacy_inconsistencies` digested the base list again for each alias it was compared with (four row aliases, two matrix aliases). `_output_section` then digested both base lists and every matrix row once more | `_digest_once` keeps the digest of a named part (`rows_matrix`, `row_objects`, one matrix row) for one invocation. It is keyed by name, never by `id()`, so a temporary list cannot be mistaken for it. Every alias is still digested on its own. A digest that raises is not kept. When either base list is not an exact list or tuple, nothing is reused, because the alias checks read such a value as empty |
| 2 | `_fits` measured about 70,000 texts a receipt through a function call each | For an exact `str` the same estimate is computed in place. A text subclass still goes through `_text_cost` |

The receipt is the same. Over the 45 golden responses the output section is identical on the old and the new code. In five whole receipts, two runs of the old code differ in exactly the fields in which old and new differ (the process id, and the test provider's varying outputs with the digests over them); beyond those, only the changed file's own size and hashes differ.

Measured alternately in one process, 60 pairs, two rounds, old against new: median 45.5 and 42.4 ms against 36.9 and 35.5 ms; p95 66.3 and 50.3 ms against 43.2 and 40.2 ms.

`tests/test_v6_receipt_work_once.py` (62 tests) fixes the result and the count, never the clock. On the old code only its two tests of the new counting fail. The T2, paired T2, M1 and M3 budgets are unchanged.
