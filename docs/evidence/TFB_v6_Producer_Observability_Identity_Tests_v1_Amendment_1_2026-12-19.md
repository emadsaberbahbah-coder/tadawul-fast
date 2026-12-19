# Score v6 producer observability: identity tests v1, amendment 1

**Status:** DRAFT for approval, 19 Dec 2026. It amends `TFB_v6_Producer_Observability_Identity_Tests_v1_2026-12-19.md` after ChatGPT's HOLD of #1319 at `a6c0e2f9` (findings R2 to R5).

Registered v1 and this amendment together are the acceptance criteria for PR1. The original 45 golden digests are kept unchanged. No numerical limit is relaxed.

## 1. Chronology (R5)

| When (19 Dec 2026, Riyadh) | Commit | What |
|---|---|---|
| 13:56 | `e2f2688c` | Identity tests v1 drafted; 45 golden digests recorded from production code identical to `main` `82b0d404`. No PR1 code existed. PR1 was written after this commit, in a separate worktree |
| 14:34 | `96c26cd5` | Harness fix: the route's `CORE_ENGINE_SOURCE` global is pinned (test-order dependence in G7). Digests unchanged |
| 14:41 | `a6c0e2f9` | Scope notes written into v1 while PR1 was being built. They are **withdrawn from v1** (v1 is back to its `96c26cd5` text). The parts that stand are restated below as amendment items |
| 14:53 and 15:15 | `1bfbbd56`, `4cb586a9` | A preliminary PR1 was committed (#1320) |
| 15:50 | — | ChatGPT's HOLD (R1 to R5) |
| this commit | — | This amendment, the HTTP-byte digests (A3), and the corrected amendment 1 of the budgets |

The #1320 results so far are preliminary engineering evidence. After this amendment is approved and #1319 is merged, PR1 is rebuilt and rerun against the frozen revision. No threshold is chosen or relaxed on the basis of the preliminary results.

## 2. Amendment items

### A1. Receipt acceptance matrix (R4), frozen

| Condition | Required behaviour |
|---|---|
| No opt-in header | Byte-identical legacy response (the HTTP body, A3) |
| Explicit opt-in, flag off, missing key or invalid context | Status only (`meta.producer_receipt_status`); business payload unchanged |
| Valid opt-in | Authenticated receipt and status |
| Receipt construction failure | Bounded failure status; business payload unchanged |
| Emergency fallback | No receipt and no evidence. The status reads `not_qualifying:emergency_fallback`, and the response can never qualify |
| No transport response | A failed sync-side record only; a producer receipt is never manufactured (PR2) |

Normal endpoint authentication holds in every case. A request that fails authentication receives the existing error, and nothing else.

### A2. Classes of a published row

Each published row is classified as one of: `scored_here`, `cached_stamped`, `cached_unstamped`, `substitute_scorer`, `fallback_row`, `unresolved`, `unscored`, `no_event`. Only `scored_here` and `cached_stamped` can count toward `scorer_verifiable`.

- `unresolved` (A5): the row's published score matches no authenticated scoring evidence, or matches more than one.
- `unscored`: the row was published with a blank overall score.

### A3. I1: HTTP response bytes (R3)

The 45 canonical digests stay. `GOLDEN_HTTP` adds the same 45 cases served through the FastAPI endpoint (`POST /v1/analysis/sheet-rows?include_matrix=true`). They are compared as SHA-256 of the response body bytes, so key order and number formatting are covered.

These digests were recorded in this PR from production code identical to `main` `82b0d404`, and they repeat exactly. I1 requires both sets with the flag off and with the flag on. I2 requires that an opted-in response, once the two receipt keys are removed, equals the canonical digest.

### A4. I3: the scorer's clock fields

`compute_scores` writes `scoring_updated_utc` and `scoring_updated_riyadh` from the wall clock, so they differ between any two runs, on or off.

I3 checks that these two fields are present and well formed in every run, and that every other field is identical. PR1 writes no field into a row (A5), so there is no other exception.

### A5. I6: snapshot and cache provenance (R2)

**Registered cases.** These run on the engine's sheet-rows merge path (workbook rows, snapshot fill, live overwrite) and in the enriched-quote factory, with synthetic inputs, receipts on:

| Case | Situation | Required receipt result |
|---|---|---|
| S1 | Failed refresh; the same-page snapshot supplies the score | The published old score resolves to no evidence: `unresolved`, not verifiable |
| S2 | Failed refresh; a cross-page snapshot supplies the score | `unresolved`, not verifiable |
| S3 | Fresh price, but the fresh row carries no score | `unresolved`, not verifiable |
| S4 | The fresh score replaces the snapshot score | Resolves uniquely to this request's scoring event: `scored_here` |
| S5 | A provenance stamp from an earlier scoring, after the row's score changed | The stamp does not resolve: `unresolved` or `cached_unstamped`, never `cached_stamped` |

In each case, the published values are identical on and off.

**Rule: the winning score resolves uniquely.** A published row's scored fields must match exactly one item of authenticated evidence. The fields are `overall_score`, `overall_score_raw`, `overall_penalty_factor`, `scoring_schema_version` and `scoring_recommendation_source`, where the page has them. The evidence is either:
- a canonical scoring event of this request, through its output patch; or
- for a row served from the cache, a provenance stamp whose recorded scored fields match.

With settlement, the published pass (the `f7_settle` tag) selects among passes. No match makes the row `unresolved`. More than one distinct item of evidence, with no published pass to decide, also makes it `unresolved`.

**Metadata isolation.** With `TFB_PRODUCER_PROVENANCE` on, no provenance field appears on any output surface:
- the sheet-rows response, legacy and compact;
- both enriched-quote interfaces;
- engine snapshots and cache entries.

The test calls each surface.

The original I6 cases stay: cold, warm, and two simultaneous callers in both orders (one opted in, one not).

### A6. I5: retries and quota (R3)

A counting fake HTTP transport sits beneath the real provider modules. It returns scripted responses, including transient HTTP 429 and 5xx answers, so the providers' own retry logic runs. Over a four-page sync, cold then warm, these must be identical on and off:
- HTTP attempts per provider, endpoint and symbol;
- retries;
- the providers' own quota accounting (EODHD request units, which are charged per HTTP attempt);
- circuit-breaker state;
- cache hits, misses and writes;
- single-flight leads and joins.

### A7. Recovery path (R3)

An unanswered transport attempt gets an explicit unsuccessful transport record on the sync side, and no producer receipt is manufactured. This is tested in PR2.

PR1's part: a request that fails before its response (an exception, a cancelled task, a client disconnect) builds no receipt, and its collector holds nothing afterwards.

### A8. Near deadline (R3)

The 1-second proxy fixture stays. To it are added the 5,400-second sync budget's boundaries: before a page fetch, between batches, and before a retry. With a deterministic clock and receipts on and off, the sync takes the same continue or stop decision at each boundary whenever the remaining budget exceeds the receipt overhead accumulated so far. That overhead is bounded by T2 per batch and T3 per sync. A boundary inside that margin is reported, not hidden, and in both modes the sync never starts a batch it cannot finish.

This runs in PR2, where the sync carries the opt-in. PR1 supplies the server-side bound.

### A9. I9: timing and memory

I9 is measured as amendment 1 of the budgets now states (R1):
- paired complete requests through receipt attachment and serialization;
- the registered warm-up, sample count, percentile and cache conditions;
- M1 per request and cumulative;
- M3 as the receipt's added encoded bytes.

### A10. I10: privacy

Per A1: the emergency fallback carries no receipt and no evidence. Logs, error bodies and every response of the failure cases carry no receipt field, no key, no context value and no input record.

## 3. Registration rule

Registered v1, this amendment, the 45 canonical digests and the 45 HTTP-byte digests are registered together. PR1 passes them unchanged. A test changes only by a further dated amendment that ChatGPT approves.
