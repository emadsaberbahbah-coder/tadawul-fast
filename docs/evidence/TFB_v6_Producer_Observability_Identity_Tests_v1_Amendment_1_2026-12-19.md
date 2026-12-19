# Score v6 producer observability: identity tests v1, amendment 1

**Status:** DRAFT for approval, 19 Dec 2026. It amends `TFB_v6_Producer_Observability_Identity_Tests_v1_2026-12-19.md` after ChatGPT's HOLD of #1319 at `a6c0e2f9` (findings R2 to R5), revised after the second HOLD at `fc7775db` (five findings, numbered here Q1 to Q5) and the third HOLD at `18dd826e` (Q1, Q4 and Q5 narrowed).

Registered v1 and this amendment together are the acceptance criteria for PR1. The original 45 golden digests are kept unchanged. No numerical limit is relaxed.

## 1. Chronology (R5)

| When (19 Dec 2026, Riyadh) | Commit | What |
|---|---|---|
| 13:56 | `e2f2688c` | Identity tests v1 drafted; 45 golden digests recorded from production code identical to `main` `82b0d404`. No PR1 code existed. PR1 was written after this commit, in a separate worktree |
| 14:34 | `96c26cd5` | Harness fix: the route's `CORE_ENGINE_SOURCE` global is pinned (test-order dependence in G7). Digests unchanged |
| 14:41 | `a6c0e2f9` | Scope notes written into v1 while PR1 was being built. They are **withdrawn from v1** (v1 is back to its `96c26cd5` text). The parts that stand are restated below as amendment items |
| 14:53 and 15:15 | `1bfbbd56`, `4cb586a9` | A preliminary PR1 was committed (#1320) |
| 15:50 | — | ChatGPT's HOLD (R1 to R5) |
| 15:59 | `fc7775db` | This amendment, the HTTP-byte digests (A3), and the corrected amendment 1 of the budgets |
| 16:05 | — | ChatGPT's second HOLD: R4 and R5 closed; A3, A6 and A7 accepted; five findings remain (Q1 to Q5 below) |
| 16:12 | `18dd826e` | Q1: memory and cache pairing (amendment 1 of the budgets, A9). Q2: provenance bound to the cache-entry generation (S6). Q3: the publication choice captured directly (S7). Q4: both sides of the deadline (A8). Q5: the complete effective request (A11). v1 and both digest sets unchanged |
| 16:17 | — | ChatGPT's third HOLD: Q2 and Q3 approved; M1 and the CI cache restoration accepted; Q5's effective parameters approved except credentials in the query string. Three items remain: Q4 (no compensation of the production budget), Q1 (worker and cache lifetime in the rehearsal), Q5 (query-string credentials); plus one S7 wording correction |
| this commit | — | Q4: the production budget unchanged, receipt-adjusted timing diagnostic only, a run whose decision the receipt could have moved is rejected (A8). Q1: a witness on all four rehearsal requests proves worker, cache lifetime, key and generation (budgets protocol). Q5: credential-bearing query strings rejected before hashing; query keys checked on their own (A11). S7 wording corrected. v1 and both digest sets unchanged |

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
| S6 (Q2) | Two cache entries with identical values in all five scored fields, but different provider profiles and different input prices. Entry A is unstamped; entry B is stamped. Run in four orders: A then B, B then A, A while B's stamp is live, and B after its stamp is evicted (by TTL and by the entry cap) | A is `cached_unstamped`, never `cached_stamped`, in every order. B is `cached_stamped` only while its own stamp is live and its cache entry is the one stamped; after eviction, or after the key is rewritten by a newer entry, B is `cached_unstamped` |
| S7 (Q3) | Settlement with a synthetic scoring transition (pass 1 publishes 71.75, the settled final pass 81.00), in three modes, plus a settlement that changes nothing and writes no tag | Observe: the row resolves to pass 1 (71.75), though the tag shows 81.00. Enforce outside the configured pages: pass 1 (71.75). Enforce inside the pages: the settled final pass (81.00). Unchanged settlement without a tag: the recorded choice is pass 1, and the row resolves to pass 1's scoring event even when the settlement's own scoring calls produced equal scores (tested in observe and in enforce mode). In every mode, the shadow result is recorded as diagnostic only and never selects |

In each case, the published values are identical on and off.

**Rule: the winning score resolves uniquely.** A published row's scored fields must match exactly one item of authenticated evidence. The fields are `overall_score`, `overall_score_raw`, `overall_penalty_factor`, `scoring_schema_version` and `scoring_recommendation_source`, where the page has them. The evidence is either:
- a canonical scoring event of this request, through its output patch; or
- for a row served from the cache or from a single-flight join, the provenance stamp bound to **the cache-entry generation actually returned**, or to the single-flight result actually shared (Q2, below).

A score match alone never selects evidence. A stamp is never found by the values of the scored fields: two different scorings can produce identical values (S6).

**Settlement (Q3).** The `f7_settle` tag does not establish the published pass: in observe mode the engine publishes pass 1 and the tag describes the shadow's final pass. The settlement function's actual publication choice is therefore captured directly, at the point where it returns the row: pass 1, the settled pass `k`, a holdback, or an unresolved publication. Only that recorded choice selects among the symbol's passes. The shadow result stays in the receipt as a diagnostic.

No match makes the row `unresolved`. More than one distinct item of evidence, with no recorded publication choice to decide, also makes it `unresolved`.

**Generation binding (Q2).** Each write into the scored-row cache gets a generation number, held in the cache's own entry record beside the value, never in the value. A cache hit reports the generation of the entry it actually returned. A stamp is stored under the cache key and that generation, and a hit resolves only to the stamp of its own generation. A single-flight join resolves only to the stamp the leader recorded for the result it shared. When the original evidence is missing (no stamp was written, the stamp was evicted, the entry was rewritten, or the provenance flag was off when the entry was written), the row is `cached_unstamped`: unverifiable, and never filled in by a match of values.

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

### A8. Near deadline (R3, revised for Q4)

The 1-second proxy fixture stays. To it are added the 5,400-second sync budget's three checkpoints: before a page fetch, between batches, and before a retry.

**The finding (Q4).** The budget predicate stops when the remaining budget is zero or less. At an elapsed 5,399.950 s the sync continues; 100 ms of receipt overhead makes it stop. That overhead is within T2, yet it changes the decision. A compensation of the budget for receipt time is not acceptable either: it changes production behaviour, and a proportional attribution of transfer time can credit ordinary network delay to the receipt and reverse a stop decision.

**The rule.** The production budget is unchanged. The sync's monotonic clock and its existing predicate decide every continue or stop, timeout and partial publication, in both modes, with no compensation for receipts. Receipt-adjusted timing exists only as a diagnostic:
- In every opt-in sync, at each checkpoint, the sync records its actual decision and the decision it would take on the receipt-adjusted elapsed time (the actual elapsed time less the receipt's measured time: the server's measured receipt time reported in the status, plus the sync's own receipt handling).
- Where the two differ at any checkpoint, the receipt could have moved a decision, and the whole sync is not qualifying (`deadline_decision_affected`). The adjustment can over-attribute ordinary delay to the receipt; here that can only reject more runs, never qualify one.
- In the rehearsal, the paired syncs (receipts on and off) must take identical continue or stop, timeout and partial-publication decisions. Any actual difference blocks qualification.

**Registered test.** With a deterministic clock, at each of the three checkpoints:
- *Equal elapsed times.* At 50 ms below, exactly at, and 50 ms above 5,400 s, receipts on and off take the identical decision. This shows that the receipt code does not touch the clock or the predicate.
- *Injected overhead that moves a decision.* With an injected receipt overhead of 100 ms, of the T2 p95 bound accumulated over the sync, and of the whole T3 bound, at an elapsed time where that overhead carries the clock across the boundary (for example 5,399.950 s plus 100 ms): the decision differs, and the test asserts that qualification rejects the run as `deadline_decision_affected`.
- *Injected overhead that moves nothing.* The same overheads far from the boundary: identical decisions, and no rejection on this ground.

T3 is measured against matched complete syncs: the same pages and symbol lists, one sync on and one off, in alternating order across sync windows, each run to completion under the unchanged budget. Their decisions are compared as above.

This runs in PR2, where the sync carries the opt-in. PR1 reports the server's measured receipt time in the status, which PR2 needs.

### A9. I9: timing and memory

I9 is measured as amendment 1 of the budgets now states (R1, revised for Q1):
- paired complete requests through receipt attachment and serialization;
- the registered warm-up, sample count and percentile;
- cache states demonstrably matched within each pair, with no pair excluded;
- M1 retained memory checked on every one of the 300 requests (each at most 64 KiB), and in total over the 300 strictly less than 1 MiB;
- M3 as the receipt's added encoded bytes.

### A11. Effective request binding (Q5)

**The finding.** The route also takes risk, confidence, investment-period, horizon and minimum-ROI parameters from the query string, and they reach the engine through the merged request. Two requests with identical POST bodies but different `horizon_days` and `min_roi` query values produce different merged requests.

**The rule.** The receipt binds the complete effective request: the merged request after query values fill the body (the route's own merge rule), together with the `mode` and `include_matrix` arguments and the response shape. Every key is bound with its value, and a digest is taken over all of them. Digests of the body as received and of the query string as received are bound beside it.

Credentials are never bound, hashed or echoed: `token`, `x_app_token`, `x_api_key`, `authorization` and any key of the same names.

**Query-string credentials (Q5, round 3).** The route takes `token` from the query string separately, so it disappears from the merged request but stays in the raw query string. After normal authentication, and before anything is hashed, the decoded query string is checked on its own, independently of the merged body: every decoded query key must be in the allowlist, and no key may be credential-named. A credential-bearing query string is rejected from research qualification at once, with status only (`not_qualifying:credential_in_query`); no digest of the query string or of the request is computed, and no part of it enters the response.

A request outside the supported form is not qualifying and gets status only, with the business payload unchanged:
- a decoded query key outside the allowlist, or any credential-named query key (checked first, before hashing);
- a merged key outside the route's registered allowlist;
- a credential-named key inside the body;
- a scalar query key given more than once;
- a value that has no canonical JSON form.

The allowlist is the route's page aliases (`sheet`, `page`, `sheet_name`, `sheetName`, `page_name`, `pageName`, `worksheet`, `name`, `tab`), its symbol aliases (`symbols`, `tickers`, `tickers_list`, `selected_symbols`, `selected_tickers`, `direct_symbols`, `symbol`, `ticker`, `code`, `requested_symbol`), the keys the sync sends today (`refresh`, `include_meta`, `request_id`), and `limit`, `offset`, `top_n`, `include_matrix`, `risk_level`, `risk_profile`, `confidence_level`, `investment_period_days`, `horizon_days`, `min_expected_roi`, `min_roi`, `min_confidence`, `schema_only`, `headers_only`, `mode` and `response_shape` (the query value first, then the body's, as the route reads it). A new key reaches qualification only by a further approved amendment.

**Registered test.** One POST body sent with two query strings that differ only in `horizon_days` and `min_roi`:
- the two effective-request digests differ;
- each receipt verifies against its own expected context;
- each fails verification against the other request's expected context.

A second pair, where the body already holds `horizon_days`, so that the route ignores the query value: the effective requests are equal, the query-string digests differ, and each receipt still verifies only against its own request.

A third case: a valid request authenticated by header that also carries an unused `token` in the query string. Normal authentication succeeds as today; the receipt status is `not_qualifying:credential_in_query`; the business payload is unchanged; no request or query digest is computed; and the token's value appears nowhere in the response, the logs or the counters.

Unsupported forms: each of the kinds above gets `not_qualifying`, with the business payload unchanged and no credential value anywhere in the response.

### A10. I10: privacy

Per A1: the emergency fallback carries no receipt and no evidence. Logs, error bodies and every response of the failure cases carry no receipt field, no key, no context value and no input record.

## 3. Registration rule

Registered v1, this amendment, the 45 canonical digests and the 45 HTTP-byte digests are registered together. PR1 passes them unchanged. A test changes only by a further dated amendment that ChatGPT approves.
