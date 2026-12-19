# Score v6: producer observability, acceptance contract v1

**Status:** DRAFT for approval, 19 Dec 2026. Nothing is built.

The draft follows ChatGPT's ruling of 19 Dec 2026. That ruling approved the design direction in principle, with amendments R1 to R5 to be incorporated before PR1. The draft also follows the owner's option-2 decision (`docs/evidence/TFB_v6_Option2_Owner_Decision_2026-12-19.md`).

The contract is frozen once ChatGPT approves it and the owner says yes. Every PR below is reviewed against it.

## 1. Purpose

Make each published market-page row provable for research. The evidence must show:
- which worker scored the row, with which code and settings;
- which inputs it used, and when each was acquired;
- how the row travelled to the workbook.

A new v6 trial can then bind the production v5 rows (its comparator) to their producer and to a common vintage with v6.

Production behaviour must be identical with the observability on or off. The work is research evidence only. It never decides a trade, a page, a ranking or a recommendation.

## 2. The production path (R1)

- The four ranked market pages are produced by **`/v1/analysis/sheet-rows`**, served by `routes/analysis_sheet_rows.py` (4.9.0). They are not produced by `/v1/advanced/sheet-rows`.
- The sync gateway excludes `/v1/advanced/*` from the safe market chain, and that firewall is preserved.
- The analysis router evaluates several candidates by payload quality; the direct engine is a fallback.
- The existing candidate selection, quality comparison, tie-breaking and fallback behaviour are preserved. The receipt authenticates **the actual selected result after normalization and projection**, which is what the router returns.
- There is no rerouting and no parallel or duplicate scoring request.

## 3. Execution evidence E1 to E4 (R2)

| Evidence | Acceptance condition |
|---|---|
| E1 | Worker, boot, deployment and execution continuity: instance id, worker pid, worker boot time, deployment commit (`RENDER_GIT_COMMIT`), and one worker for the whole batch. Health reads only corroborate this evidence; they never establish it |
| E2 | The executing scorer's digest (SHA-256 of `core/scoring.py` as loaded) matches the registered baseline: scorer 5.12.0, commit `167307a7bf9a14ecbd9296a7e38221f14d6bde80` |
| E3 | Each row records the canonical path taken, acquisition status, actual horizon, contributing factors, effective weights, penalties, fallback status, and the settlement pass that was published |
| E4 | An authenticated batch receipt covers E1, E2 and E3, the effective-configuration and source-manifest digests, the UTC batch start and finish times, the inputs (section 4), every binding field of section 5 and the delivered output (section 5) |

Further conditions:
- **Frozen configuration.** The effective configuration and a source manifest are frozen. The manifest is an explicit allowlist of non-secret settings, each with its resolved default: `SCORING_*`, `TFB_SCORE_*`, flow, candle momentum, risk and confidence penalties, and settlement.
- **Registered weights.** The registered monthly weights stay as they are: valuation 0.30, momentum 0.20, quality 0.20, growth 0.15, opportunity 0.15.
- **Missing inputs versus a substitute scorer.** The scorer's legitimate behaviour on missing inputs is recorded as such. That behaviour is the pinned v5 score "as production computes it, its own fallbacks included". It is kept distinct from an unverified substitute scorer, such as an adapter or proxy path that did not run the pinned scorer. A row from a substitute scorer is never `scorer_verified`.

## 4. Common vintage (R3)

- Immutable, retrievable input snapshots, or equivalent replayable records, are kept with their digests. A digest alone is not enough.
- For each row and input group (price, fundamentals, estimates, targets), the record keeps:
  - provider;
  - original acquisition time and availability time, preserved for cached, restored and merged fields;
  - cache or restore status;
  - snapshot digest;
  - fiscal period, currency, units and adjustment basis;
  - explicit missingness.
- Issuer identity, eligibility, classifications, peer membership and excluded names are recorded.
- The field-by-field comparison rules are frozen in the new protocol, including missingness, fiscal periods, units, currency and adjustment basis.
- The pinned v5 must stay replayable if production changes during a trial.
- The 0.5% price check is a discrepancy screen only. It cannot establish common vintage on its own.

## 5. The publication chain (R4)

- **Binding.** Each receipt is bound to the run, attempt, workflow head, writer leg, recovery cycle, page, ordered request digest, batch and individual transport attempt. Each retry has its own receipt.
- **Attempts with no response.** A transport attempt that receives no response gets an explicit unsuccessful transport record on the sync side. A producer receipt is never manufactured for it.
- **The winning row.** The winning row is tracked through retries, deduplication, restoration, quarantine, ranking and final publication.
- **What the sync consumes.** The receipt's output digest covers what the sync actually consumes: the typed cells of `rows_matrix` and the headers, not only `row_objects`. A response whose `row_objects` and `rows_matrix` disagree fails verification. The reviewer reproduced exactly that case.
- **Writer payload.** The final writer payload is reconciled with the existing typed RAW payload digest, `core/sheet_payload_digest.market_payload_evidence`. It is also reconciled with both independent B1 workbook reads.

## 6. Qualification stays separate (R5)

- B1.1 may establish `scorer_verified`, and only with complete, unambiguous, verified receipt coverage of every published row on all four pages. Coverage is checked before duplicate reconciliation.
- A cached score keeps its original scoring worker, code, configuration, inputs and published settlement pass. Missing or conflicting provenance on any row prevents verification.
- `common_vintage_verified` stays NULL until B2.
- `bound` stays FALSE throughout diagnostic operation.
- Missing, conflicting, replayed or unverifiable evidence prevents qualification.
- Existing diagnostic records are never promoted retrospectively.

## 7. Authentication and handling

The ruling approves this design without a separate endpoint.

- The existing authenticated analysis endpoint carries a request-specific opt-in header. Without the header, a caller receives a byte-identical response.
- The receipt carries:
  - a canonical serialization;
  - a key identifier;
  - a unique nonce;
  - the signed content: E1 to E3, the effective-configuration and source-manifest digests, the UTC batch start and finish times, and the full request context of section 5 (run, attempt, workflow head, writer leg, recovery cycle, page, ordered request digest, batch and transport attempt).
- **Signing.** HMAC-SHA256 is acceptable inside the trusted producer and sync boundary. Its verifier holds an equivalent signing capability. If producer-only authentication is ever required, asymmetric signing replaces it.
- **Keys.** Replay protection is enforced and key access is restricted. The owner creates the signing secret in Render and in GitHub. Claude handles its name only, never its value.
- **Where receipts go.** Receipts stay out of workbook cells, logs, error-body diagnostics and public workflow artifacts. Collection is restricted to trusted production targets.
- **Storage.** Receipts go only to private append-only research tables: `v6_producer_receipts` and `v6_producer_rows`. Each is read back after writing.
- **Failure.** If observability fails, production continues; the failure is counted and logged without content. Research qualification fails closed.

## 8. Identity tests, registered before PR1

| Test | Required result |
|---|---|
| Legacy caller without the header | Identical response, with deterministic clocks and ids |
| Opt-in caller | Identical business payload once the receipt metadata is removed |
| Scoring and settlement | Identical scores, recommendations, penalties and selected passes |
| Publication | Identical typed cells, ordering, rankings, Top 10 and decisions |
| Provider activity | Identical requests, retries, cache behaviour and quota consumption |
| Cache and concurrency | Cold, warm, restored and simultaneous callers keep their behaviour |
| Failure injection | A missing receipt, a signing failure, corrupt authentication or a BigQuery outage leaves production unchanged |
| Evidence integrity | Altered, duplicated, replayed, swapped or incomplete evidence fails qualification |
| Timing | Numerical latency and memory budgets, declared with a measured baseline before PR1 testing starts and added here by a dated amendment; timeout and partial-publication decisions unchanged |
| Privacy | No receipt or secret leaks into logs, artifacts or sheets |

The tests include:
- the actual 25-symbol production batches;
- the recovery path;
- mixed-worker deployments;
- near-deadline runs.

## 9. Order

Each step is reviewed by ChatGPT. Every production change needs a passed registered test and the owner's word before deploy.

1. The owner's proposal and this frozen acceptance contract, including R1 to R5 and all identity tests.
2. **PR1.** Backend observability, default off.
3. **PR2.** Transport and private append-only storage, with independent read-back.
4. **PR3.** B1.1 diagnostic verification (`scorer_verified`).
5. **B2.** Prospective protocol and capture integration, with sealing disabled.
6. A full end-to-end rehearsal under production-equivalent timing.
7. A fresh registration and a separate arming review before the first formation.

## 10. B2 requirements

- B2 has a new trial identifier, a new protocol hash and a new window namespace.
- The predetermined publication is selected by an immutable binding id before capture.
- First-complete locking is preserved, as are actual exchange closing times, early closes included.
- The rehearsal thresholds are unchanged:

| Threshold | Requirement |
|---|---|
| Listed names | At least 3,000 |
| Failed names | At most 1% after three attempts |
| Duration | At most five hours, completed before 07:30 New York |
| Matched issuers | At least 1,000 distinct, with a warning below 1,150 |
| Verification | Publication, scorer and common vintage all verified |
| Checks | Both calendar controls and all three registered pre-outcome checks passed |

## 11. The owner's steps (later, each with a link and the exact values)

- Approve this contract and the build.
- Create the signing secret in Render and in GitHub; only its name is shared.
- Deploy Render when asked, after the registered identity tests pass.
- Turn the research flag on after review.

## 12. Not changed by this contract

- No sealing, schedule change, production activation or real-money authorization.
- The registered trial 1.0.2 is unchanged, and so is its outcome under option 2.
- The B1 binder stays diagnostic and opt-in.
