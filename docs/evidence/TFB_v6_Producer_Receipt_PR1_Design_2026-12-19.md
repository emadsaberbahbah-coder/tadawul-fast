# Score v6 producer observability: PR1 design (backend receipt, default off)

**Status:** DRAFT for ChatGPT's design review, 19 Dec 2026. No code yet.

This design implements sections 2, 3, 5 (the producer side) and 7 of the frozen contract (`TFB_v6_Producer_Observability_Acceptance_Contract_v1_2026-12-19.md`, SHA-256 `0942755a…`), within the budgets of amendment 1. Every statement about the current code was read at `main` `82b0d404`.

## 1. Where the published rows are made (as read)

- **Route.** `POST /v1/analysis/sheet-rows` is served by `routes/analysis_sheet_rows.py` 4.9.0. `_analysis_sheet_rows_impl` wraps `_analysis_sheet_rows_impl_core`, then applies the opt-in compact shape. Its emergency fallback builds a schema-shaped envelope.
- **Candidates.** `_impl_core` asks three candidates in turn:
  - `routes.advanced_analysis._run_advanced_sheet_rows_impl` (root);
  - `routes.advanced_sheet_rows._run_advanced_sheet_rows_impl` (advanced);
  - the core adapter.

  `_pick_best_payload` keeps the best of them by `_payload_quality_score`. If none is usable, the route falls back to the engine's instrument mode, and then to fail-soft rows. The envelope's `meta` records `best_source`, `preferred_order` and `dispatch`.
- **Envelope.** `_payload_envelope` and `_normalize_external_payload` project every row to the page contract (115 keys on the market pages) and then build `row_objects`, `rows_matrix`, the display copies and `meta`. The sync consumes `headers` and `rows_matrix`.
- **The scorer.** It is called at one place: `core/data_engine_v2.py` `_compute_scores_canonical_first(row)` calls `core.scoring.compute_scores(row)`. If that is unavailable or fails, `_compute_scores_local_fallback(row)` runs, which is a substitute scorer. The F-7 settlement (`_f7_settle_pass`) calls `_compute_scores_canonical_first` again for each pass, with `_f7_settlement_active` set.
- **Caches.** Scored rows are cached per symbol for 30 s (`MultiLevelCache`; the cache hit returns the same dict) behind a single-flight factory. They are also copied into page and symbol snapshots, which later paths may restore. Within one request, the three candidates usually share the scoring of the first one through that cache.

## 2. What PR1 adds

### 2.1 New module `core/producer_receipt.py`

Nothing in this module runs unless a request opts in, apart from the constants computed at import.

- **Flags.**
  - `TFB_PRODUCER_RECEIPTS` (off | on, default off).
  - The key, from `TFB_PRODUCER_RECEIPT_KEY` (secret, at least 32 bytes; the owner sets it later).
  - The key id, from `TFB_PRODUCER_RECEIPT_KEY_ID` (not secret).
  - `TFB_PRODUCER_PROVENANCE` (off | on, default off), for the cache stamps in 2.3.
- **E1, worker identity.**
  - `RENDER_INSTANCE_ID`, `RENDER_SERVICE_ID`, `RENDER_GIT_COMMIT`, `RENDER_GIT_BRANCH`.
  - The worker pid.
  - The worker boot time (the same import-time stamp `main.py` already keeps).
  - A per-process random worker token, so two workers can never be confused.
- **E2, the scorer.**
  - `core.scoring.__version__`.
  - The SHA-256 and the git blob id of `core/scoring.py`'s bytes as loaded, read once at import from the module's own file.
  - A flag for whether they equal the registered baseline: 5.12.0, commit `167307a7…`, its blob id pinned in the module.
- **Effective configuration.** An explicit allowlist of non-secret settings, each with its resolved value or default, and its SHA-256:
  - the `SCORING_*` names `core/scoring.py` reads;
  - `TFB_SCORING_*`, `TFB_SCORE_ROI_SOFTCAP`, `TFB_LABEL_TRUTH`;
  - `TFB_FLOW_SCORE[_WEIGHT]`, `TFB_CANDLE_STRUCTURE_MOMENTUM[_WEIGHT]`;
  - the settlement names `TFB_SCORING_SETTLE` and `TFB_SETTLE_UNRESOLVED`;
  - the engine names that change scoring inputs (forecast tuple, sanitize-primary, label truth).

  The list is pinned in code and in a test. A name outside it never enters a receipt.
- **Source manifest.** The SHA-256 of each module's bytes as loaded: the scorer, the engine, the analysis route, the two candidate routes, the core adapter, the insights builder and `core/producer_receipt.py` itself. The manifest has its own digest.
- **Collector.** A `ContextVar`. It is set only for an opted-in request and reset in `finally`. Every hook below reads it first, and does nothing when it is unset.
- **Canonical form.** JSON with sorted keys, compact separators, `ensure_ascii=True`, no NaN or infinity (after the route's own `_json_safe`), and integers and floats as Python writes them. One function makes it, and the receipt and every digest use it.
- **Signing.** HMAC-SHA256 over the canonical bytes of the whole receipt except the signature field, with the key id named. The signed content is exactly the E4 set of the contract.
- **Builder.** It takes the final envelope (after compaction, when asked) and the collector, and returns the receipt or a failure code. It never raises into the route.

### 2.2 Route (`routes/analysis_sheet_rows.py`)

- **Opt-in.** Request header `X-TFB-Producer-Receipt: v1`, plus `X-TFB-Receipt-Context`: base64url of canonical JSON, at most 4 KiB. The context carries:
  - run id, run attempt, workflow head;
  - writer leg, recovery cycle;
  - page;
  - the ordered request digest (the SHA-256 of the canonical request body);
  - batch ordinal, transport attempt;
  - client nonce, client time.

  The server recomputes the request digest. If the header is absent, or the flag is off, or there is no key, nothing at all changes. The opt-in header without a usable flag, key or context gives only `meta.producer_receipt_status` (`disabled`, `no_key` or `context_invalid`), and the response is otherwise unchanged.
- **The only route change.** In `_analysis_sheet_rows_impl`:
  1. Set the collector, then record the batch start time in UTC microseconds.
  2. Call the existing core, unchanged.
  3. Apply the existing compaction.
  4. Build the receipt from that final envelope, and record the finish time.
  5. Add `meta.producer_receipt` and `meta.producer_receipt_status`.

  The emergency fallback is covered the same way. No candidate, selection, tie-break, fallback, timeout or projection code changes.

### 2.3 Engine hooks (`core/data_engine_v2.py`)

Each hook is guarded by the collector or by the provenance flag. When both are unset, each is one context-variable read.

1. **In `_compute_scores_canonical_first`.**
   - If a collector is set, the hook first captures a JSON-safe copy of the row exactly as the scorer receives it, with its digest. After the call it records:
     - the scorer path: canonical, local fallback, or failed;
     - the output patch digest;
     - the settlement state (`_f7_settlement_active` and its pass);
     - the horizon and the effective weights the scorer used (`detect_horizon`, `get_weights_for_horizon`, with the same settings);
     - the time.
   - If the provenance flag is on, the hook also stamps the row with `_meta_scoring_provenance`. The stamp holds the worker token, scorer digest, configuration digest, input digest, pass and time, in about 1 KiB. The `_meta_` prefix is one the route already strips, and projection drops it anyway.
2. **The cache-hit return in `_get_enriched_quote_impl`.** If a collector is set, it records a cache hit for the symbol, with the row's stamp or `unstamped`.
3. **The snapshot restore paths.** The same: a restore event, with the restored row's stamp or `unstamped`.

### 2.4 Receipt content (the E4 set)

| Part | Content |
|---|---|
| Header | Receipt version, receipt id (uuid4), key id, server nonce, the client context as received and verified, and the batch start and finish times |
| E1 | As 2.1, for the whole batch |
| E2 | The scorer version, digest, blob id and baseline flag; the configuration manifest and its digest; the source manifest and its digest |
| Selection | `dispatch`, `best_source`, `preferred_order` and status, all read from the final envelope's `meta` |
| Output | Digests of `headers`, `keys`, `rows_matrix` (the typed cells, as returned) and `row_objects`; row count; and `consistent`: each `row_objects` row projected to `keys` equals its `rows_matrix` row. A mismatch is recorded, and qualification fails |
| Rows | For each published row: its ordinal, symbol, the digest of its own cells, and E3 as published (`horizon_days`, `invest_period_label`, `top_factors`, `overall_score_raw`, `overall_penalty_factor`, recommendation and scoring sources, `scoring_schema_version`, `opportunity_source`, `forecast_source`, `data_provider`, `provider_secondary`, `last_updated_utc`, `row_source`, the parsed `scoring_settlement` from `scoring_errors`, and the acquisition and settlement tags in `warnings`) |
| Row provenance | The row's scoring events in this request, its cache hit or restore with its stamp, and a classification: `scored_here`, `cached_stamped`, `cached_unstamped`, `substitute_scorer`, `fallback_row` or `no_event` |
| Inputs | Each input digest with its canonical input record: the replayable record for the rows scored in this request. A cached row names its stamp's input digest, which must be found in an earlier stored receipt |
| Coverage | Counts for each classification. `scorer_verifiable` is TRUE only if every published row is `scored_here` or `cached_stamped` by the registered scorer and configuration, with no conflict |
| Signature | HMAC-SHA256 |

The producer never sets `scorer_verified`. B1.1 (PR3) decides that from stored receipts, against all four pages, before duplicate reconciliation, as section 6 of the contract requires.

### 2.5 Common-vintage scope in PR1

PR1 keeps, for each row:
- the scorer's actual input record, which is replayable through the pinned scorer;
- the acquisition fields the engine already holds: provider, secondary provider, `last_updated_utc`, and the acquisition and cache tags.

It does not yet keep the original acquisition and availability time for each input group (price, fundamentals, estimates, targets), nor fiscal period, units and adjustment basis for each group. These are written as explicitly `unavailable`.

Recording them takes provider-level changes, so I propose a separate **PR1b** after PR1 and before B2. `common_vintage_verified` stays NULL until then, as the contract already requires.

## 3. Failure behaviour

- Any receipt error is caught. The response goes out without a receipt and with `producer_receipt_status = failed:<class>`. Nothing else changes, and no content is logged.
- A receipt larger than 512 KiB is not sent; its status reads `oversize`.
- A missing receipt, a failed signature or an invalid context means the sync records an unsuccessful transport (PR2), and qualification fails closed.
- Positive issuance (ZQ-26 ruling of 21 Dec 2026; implementation notes, section 51). Every authenticated opted-in response carries exactly one `X-TFB-Producer-Receipt-Status` header:
  - `issued`: a receipt is attached.
  - `declined:meta`: the metadata could not be withheld safely, and the response is the legacy one with no producer field.
  - Otherwise, the reason attached instead of a receipt (for example `disabled` or `failed:<class>`).
  A response without the opt-in carries no such header.
- Registered consumer rule, which PR2 must enforce before accepting any receipt. A receipt is recognized only when all of these hold:
  - exactly one header reading `issued`;
  - a verified signature;
  - a matching request and context;
  - replay checks;
  - verification of the delivered-response digest;
  - the existing qualification rules.

  Responses are treated as follows:
  - `declined:meta`: reject the receipt and ignore both `meta.producer_receipt` and `meta.producer_receipt_status`.
  - Any other reason: reject the receipt.
  - An opted-in response whose header is missing, malformed, duplicated or conflicting: invalid, so reject the receipt.

## 4. Out of scope for PR1

- The sync transport and the private tables (PR2).
- B1.1 verification (PR3).
- PR1b.
- The B2 protocol.
- Any flag turned on, any secret, any deploy.

## 5. Tests

PR1 must pass the registered identity tests (`TFB_v6_Producer_Observability_Identity_Tests_v1_2026-12-19.md`). These are the golden responses recorded from `main` before PR1, plus the engine identity checks. It must also pass its own unit tests and a mutation check of every guard.

## 6. Questions for the reviewer

1. Is attaching the receipt in `_analysis_sheet_rows_impl`, after compaction, the right place for "the actual selected result after normalization and projection"?
2. Is the cache-and-restore treatment acceptable, given the 30 s cache, single flight and snapshots? Unstamped means unverifiable. The provenance stamp is a separate research flag, internal and stripped, at about 1 KiB a row.
3. Is it acceptable to defer the per-group acquisition times to PR1b, with `common_vintage_verified` NULL until then?
4. Is the opt-in-without-flag behaviour right: only a status key, response otherwise unchanged?

## 7. Revision after ChatGPT's round-1 review (19 Dec 2026, HOLD at `a6c0e2f9`)

The rulings, and what changes in the design (sections 2 to 6 above stand where this section does not change them):

| Question | Ruling | Design change |
|---|---|---|
| (a) Attach after compaction | YES | (1) Before compaction, the receipt checks the legacy envelope's consistency (every row object against its `rows_matrix` row). (2) It then authenticates the delivered shape: `headers`, `keys`, `rows_matrix` and `row_objects` for a legacy response, or `contract.headers`, `contract.keys` and `rows` for a compact one. (3) It binds the effective request parameters, query overrides included: page, symbols, limit, offset, top_n, include_matrix, schema_only, headers_only, mode and response shape, each with its value and their digest. This is beside the digest of the body as received |
| (b) Cache, restores, stamp | CONDITIONAL, on R2 | See 7.1 and 7.2 |
| (c) PR1b for acquisition times | YES | Unavailable evidence is marked explicitly. PR1b is completed before B2. `common_vintage_verified` stays NULL until B2 verifies it; no retrospective promotion |
| (d) Opt-in without flag, key or context | YES | Status only, per the acceptance matrix (identity-test amendment A1) |

### 7.1 The winning score resolves uniquely (R2)

**The finding.** The snapshot path can publish an old score without a scorer call in the request. ChatGPT reproduced four cases on the engine's sheet-rows merge path (workbook rows, snapshot fill, live overwrite). A symbol may also have a scoring event in the request whose value was not the one published.

**The rule.** Event presence no longer classifies a row. A published row's scored fields must match exactly one item of authenticated evidence. The fields are `overall_score`, `overall_score_raw`, `overall_penalty_factor`, `scoring_schema_version` and `scoring_recommendation_source`. The evidence is either:
- a canonical scoring event of this request, through its output patch; or
- for a row served from the cache, a provenance stamp that recorded the same scored fields.

With settlement, the published pass (the `f7_settle` tag) selects among the symbol's passes. No match, or more than one distinct item of evidence, makes the row `unresolved`, which is never verifiable. A row published with a blank overall score is `unscored`.

### 7.2 Provenance stamps leave the row (R2)

**The finding.** A field injected into the row can outlive the score it describes, and both enriched-quote interfaces pass it through.

**The change.** With `TFB_PRODUCER_PROVENANCE` on, the stamp goes into a bounded side table inside `core/producer_receipt.py`, keyed by the symbol and the digest of the scored fields as written into the row. Nothing is written into any row.

A cache hit or a single-flight join looks the stamp up by the row's current scored fields. The consequences:
- If the score changed after stamping, there is no match, and the row is not `cached_stamped`.
- Two distinct stamps under one key are ambiguous, and so `unresolved`.
- The side table expires its entries after twice the scored-row cache window, and holds at most 60,000 entries.

**Isolation** is then true by construction, and the registered test calls every output surface.

### 7.3 Effective weights (ruling b)

Each canonical event records the weights the scorer actually used: its horizon preset, after the flow adjustment when the scorer's flow conditions hold, and after missing-factor normalization. That is, only the factors with a positive weight and a non-blank score, renormalized to sum to 1. These are read from the scorer's own patch and presets.

As a check, the event records whether those weights and the patch's component scores reproduce the patch's `overall_score_raw` to within its 0.01 rounding. The contributing factors are listed with their scores and normalized weights.

### 7.4 Emergency fallback (R4)

The emergency fallback gets no receipt and no evidence. Its status reads `not_qualifying:emergency_fallback`.

## 8. Revision after ChatGPT's round-2 review (19 Dec 2026, HOLD at `fc7775db`)

ChatGPT closed R4 and R5 and accepted A3, A6, A7, the T2 timing method and the M3 byte measurement. Five findings remained (Q1 to Q5). Where this section changes sections 2 to 7, this section governs.

After the third HOLD at `18dd826e`, ChatGPT approved 8.1 (Q2) and 8.2 (Q3), M1 and the CI cache restoration, and 8.3 except for credentials in the query string. Subsections 8.4 to 8.6 below are revised for that review.

### 8.1 Stamps bound to the cache-entry generation (Q2, replaces the key of 7.2)

**The finding.** ChatGPT reproduced a collision on the engine's cache-hit path with the 7.2 lookup rule. Two entries had identical values in all five scored fields, but different provider profiles and input prices. Entry A was unstamped and entry B stamped, and retrieving A matched B's stamp. Equal values do not mean the same scoring.

**The change.**
- The scored-row cache gives each write a generation number. The number is held in the cache's own entry record, beside the value and never inside it.
- A cache hit reports to the active collector the key and the generation of the entry it actually returned.
- The side table stores a stamp under the cache key and that generation. A hit resolves only to the stamp of its own generation.
- A single-flight leader records the stamp of the result it shares; a joiner resolves only to that.
- Missing original evidence stays unverifiable (`cached_unstamped`): no stamp was written, the stamp was evicted by TTL or by the cap, the key was rewritten by a newer entry, or the provenance flag was off at write time. Nothing is ever filled in by matching values.

The side table's bounds stay: entries expire after twice the cache window, and there are at most 60,000. Registered case S6 covers the collision and both kinds of eviction.

### 8.2 The publication choice is captured directly (Q3, replaces the selector of 7.1)

**The finding.** The `f7_settle` tag does not show the published pass. In observe mode, and in enforce mode outside the configured pages, the engine publishes pass 1 while the tag describes the v2 shadow's final pass. ChatGPT's synthetic transition published 71.75 under a tag reading 81.00.

**The change.** The settlement function records its actual choice at each place where it returns the row: pass 1, the settled pass `k`, a holdback, or an unresolved publication. Only this recorded choice selects among the symbol's scoring events. The selected event's output patch must then still match the published scored fields. The shadow result is kept in the receipt as a diagnostic and never selects. Registered case S7 covers observe, enforce outside scope, enforce inside scope, and an unchanged settlement with no tag.

### 8.3 The complete effective request (Q5, extends ruling (a))

The receipt binds the merged request after query values fill the body, as the route merges them, together with the `mode` and `include_matrix` arguments and the response shape. All keys and values are bound, with a digest over them, beside digests of the body and of the query string as received. Credentials are never bound or echoed. Requests outside the registered allowlist, with a credential inside the body, with a repeated scalar query key, or with a value that has no canonical JSON form, get status only (`not_qualifying`). Identity-test amendment A11 lists the allowlist and the registered same-body, different-query test.

### 8.4 Matched cache states (Q1, revised in round 3)

In CI the clock is deterministic, the cache is restored to one saved state before each request of a pair, and its digest is compared (accepted).

In the rehearsal, probes alone do not prove the pair matched: with more than one worker, the two probes and the opted-in request can hit one worker's cache while the legacy request misses on another. So every one of the four requests (probe, pair, probe) carries a cache witness, asked for by the value `witness` in the same opt-in header and returned in a response header, never in the body. It names the worker, the cache instance (a token minted when the worker's scored-row cache is created) and, per symbol, the cache-key digest, hit or miss, and the entry's generation. The pair is matched only when all four witnesses agree on worker, cache instance and keys, with every key a hit and identical generations. The legacy request asks for the witness only and the opted-in request for receipt and witness, so the witness work cancels in the pair. No pair is excluded: an unmatched pair is scored at the upper bound (the opted-in request's whole duration). This T2 run is kept apart from the full-sync provider-identity rehearsal.

M1 is checked on every one of the 300 requests (each at most 64 KiB retained) and in total (strictly under 1 MiB).

### 8.5 The deadline: production budget unchanged (Q4, revised in round 3, PR2)

The receipt-neutral accounting proposed in round 2 is withdrawn: compensating the budget changes production behaviour, and proportional transfer attribution can credit ordinary network delay to the receipt and reverse a stop.

The sync's monotonic budget and its predicate stay exactly as they are, in both modes. Receipt-adjusted timing is a diagnostic only. At each checkpoint an opt-in sync records its actual decision and the decision on the receipt-adjusted elapsed time (actual elapsed less the server's measured receipt time and the sync's own receipt handling). Any difference marks the sync not qualifying (`deadline_decision_affected`); the diagnostic can only reject runs. In the rehearsal, paired syncs must decide identically, and any difference blocks qualification. T3 is measured against matched complete syncs. Amendment A8 registers equal-elapsed boundary tests and injected-overhead tests that assert the rejection.

### 8.6 Credentials in the query string (Q5, round 3)

`token` can arrive in the query string, where it never reaches the merged request but stays in the raw query. After normal authentication, before any hashing, the decoded query keys are checked on their own against the allowlist, and any credential-named query key rejects the request from qualification with status only (`not_qualifying:credential_in_query`). Nothing of the query string is hashed or returned. Amendment A11 registers a valid header-authenticated request carrying an unused query token.
