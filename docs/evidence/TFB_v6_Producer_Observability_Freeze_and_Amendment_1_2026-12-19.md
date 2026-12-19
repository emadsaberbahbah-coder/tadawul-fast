# Score v6 producer observability: contract freeze and amendment 1 (performance budgets)

**Status:** Part A is recorded. Part B is a DRAFT for ChatGPT's review. The contract requires it before PR1 testing starts.

## A. Freeze

ChatGPT approved the contract `docs/evidence/TFB_v6_Producer_Observability_Acceptance_Contract_v1_2026-12-19.md` on 19 Dec 2026, at head `3c416a7b` of #1318 (merged as `82b0d404`). The contract's SHA-256 is `0942755a189ae97a430aaab5e9ca511c8569cb0f6a054566621b9c1719673903`.

The owner approved on 19 Dec 2026 at 13:38 Riyadh. The question he was answering was: freeze this acceptance contract and start building PR1 (the backend receipt, off by default, without any Render deploy)? His reply: "you can go with the best option that can benfit the full project". Claude's recommendation was to freeze and build.

From this point:

- The contract text above is **frozen**. It changes only by a dated amendment that ChatGPT and the owner both approve. This document carries the first one.
- **Authorized:** building PR1 to the contract (default off), and the preparatory documents in this PR.
- **Not authorized:**
  - any Render deploy;
  - turning any receipt or provenance flag on;
  - creating the signing secret (the owner does that later, by name);
  - sealing, schedule changes, production activation, or any real-money action.

## B. Amendment 1: numerical latency and memory budgets (DRAFT)

**Revised 19 Dec 2026 after ChatGPT's HOLD at `a6c0e2f9`** (R1: how the budgets are measured; R4: the receipt acceptance matrix). **Revised again after the second HOLD at `fc7775db`** (Q1: M1 on every request and strictly under 1 MiB in total, demonstrably matched cache states, no pair excluded; Q4: no decision difference allowed inside the overhead margin), and **after the third HOLD at `18dd826e`** (Q1: the rehearsal proves worker, cache lifetime and key for all four requests; Q4: the production budget is not compensated). The numerical limits are unchanged; the original M1 total limit (strictly under 1 MiB) is restored. ChatGPT approved Part A, the T2 timing method and the M3 byte measurement.

### Measured production baseline (read on 19 Dec 2026, Render service `tadawul-fast-bridge`, one instance, 2 CPU, 4 GiB)

| Measure | Value | Source |
|---|---|---|
| Market-page request, 25 symbols per batch, end to end | Median about 9.3 s; p95 about 12.5-13 s; largest seen 15.2 s | Intervals between consecutive completions of the same sequential client in the access log: 47 requests, 19 Dec 03:44-03:52 UTC; 59 requests, 18 Dec 20:00-20:10 UTC |
| Requests in a sync window | 330-360 requests in each of the three sync hours a day (04:00, 12:00, 20:00 UTC) | `http_request_count`, 18-19 Dec |
| Concurrency | At times two sync clients interleave, one per market job | Access log |
| Worker memory while the market pages are scored | 0.45-0.64 GB after the pre-sync restart | `memory_usage`, 60 s resolution, 19 Dec 03:50-04:20 UTC |
| Worker memory for the rest of the day | 3.4-3.7 GB of the 4 GiB limit, after other jobs that start around 04:21 and 04:31 UTC | `memory_usage`, 16-19 Dec |
| Scored-row cache | 30 s TTL (`ENGINE_CACHE_TTL_SECONDS`), at most 50,000 entries | `core/data_engine_v2.py` |

Render returns no `http_latency` series for this service, so the latency figures are end-to-end intervals. They include the client's own short work between requests, so they are upper bounds. Memory headroom is small for most of the day, and that is why the memory budgets below are strict.

### Budgets

| # | Condition | Budget | How it is checked |
|---|---|---|---|
| T1 | No opt-in header | No added work beyond one header lookup; the HTTP response body is byte-identical | I1 against the 45 canonical and the 45 HTTP-byte golden digests; a micro-benchmark of the off path under 0.1 ms per request |
| T2 | Receipts on: added time per 25-symbol batch | Mean at most 150 ms; p95 at most 250 ms | The measurement protocol below: paired complete requests, through receipt attachment and serialization. Also a CI micro-benchmark of build, canonical form and signature on the synthetic page with 125 scoring events: p95 at most 60 ms |
| T3 | Receipts on: a full market sync | At most 90 s added over the about 260 market requests; no continue or stop, timeout or partial-publication decision changes, including inside the overhead margin | Rehearsal: matched complete syncs (same pages and symbol lists, on and off, alternating), under the unchanged production budget; any decision difference blocks qualification. The deterministic-clock test of identity-test amendment A8; receipt-adjusted timing is a diagnostic that can only reject a run (Q4) |
| M1 | Receipts on: memory per request | Peak extra traced allocation at most 8 MiB per request; retained after the response at most 64 KiB **for each** of 300 consecutive complete opt-in requests, and **strictly less than 1 MiB in total** over the 300 | CI: traced memory taken before and after **every one** of the 300 requests (each difference at most 64 KiB) and across the whole run (total strictly under 1 MiB), after the warm-up of the protocol below, on a cache shown unchanged across the run (Q1) |
| M2 | Provenance stamping on (separate research flag) | At most 2 KiB per stamp; RSS growth at most 16 MiB over a full sync | CI: the largest stamp; rehearsal: Render `memory_usage` |
| M3 | Receipt size | The receipt adds at most 512 KiB of **encoded response body** per 25-row batch: opted-in response bytes minus legacy response bytes for the same request | CI on the synthetic page at its largest (125 scoring events); rehearsal: counters. (A legacy golden response is already up to 841,303 bytes; M3 limits only what the receipt adds) |
| C1 | Provider activity | Unchanged: no extra provider call, retry, cache miss or quota use | Identity test I5, with identity-test amendment A6 (retries and quota accounting) |

### Measurement protocol for T2, M1 and M3 (R1, revised for Q1)

- **What is timed.** A complete request: from the moment the handler is called to the moment the response body bytes exist. That covers the core, compaction, receipt construction and attachment, and serialization. The router's own `meta.duration_ms` is not used, because it is taken before compaction and before the receipt.
- **Pairing.** Each sample is a pair: the same request once without the opt-in and once with it. The order alternates between pairs. The added time is opted-in minus legacy.
- **Cache conditions (Q1).** Matched within a pair, and shown to be matched, never assumed from timing.
  - *CI.* The clock is deterministic, so no entry expires during a run. Before each request of a pair, the test restores the engine cache to the same saved state and records a digest of it (keys, entry generations, timestamps). A pair counts as matched only when the two digests are equal. For M1, the cache digest is the same before and after the 300-request run.
  - *Rehearsal.* Each measured pair is bracketed by two untimed probe requests for the same batch: probe, the pair (in alternating order), probe. **All four requests carry a cache witness (Q1).** The witness is asked for with the value `witness` in the same opt-in header (so the off path still reads one header), and is available only while the research flags are on. It comes back in a response header and never in the body. It names the worker that served the request (the opaque per-process token used in receipts), the cache instance (an opaque token minted when that worker's scored-row cache is created, so it changes with the cache's lifetime), and for each symbol the digest of its cache key, hit or miss, and the generation of the entry returned. The legacy request of the pair asks for the witness only; the opted-in request asks for the receipt and the witness. Both therefore do the same witness work, which cancels in the pair. The pair counts as matched only when all four witnesses show the same worker, the same cache instance, the same keys, every key a hit, and identical generations. Anything else (another worker, a restarted worker or cache, a miss, a changed generation) makes the pair unmatched. A witness-only response body is byte-identical to the legacy body; that is tested.
  - *Isolation.* The T2 rehearsal with its probes and witnesses is a separate run. It is never part of the full-sync provider-identity rehearsal of C1 and identity test I5, which sends no extra requests.
  - *No exclusion.* No pair is ever dropped. A pair that is not shown matched (an expiry, a concurrent writer, a cold entry) stays in the sample, and its added time is taken at an upper bound: the opted-in request's whole duration. So an unmatched pair can only make the mean and the p95 worse, and slow observations are never removed. The count of unmatched pairs is reported.
- **Warm-up and samples.** 5 pairs are discarded first. Then 50 pairs in CI; in the rehearsal, every 25-symbol batch of one market page's symbol list is paired, in the separate run described under *Isolation*.
- **Statistics.** Arithmetic mean, and p95 by the nearest-rank method over the added times.
- **M3.** Opted-in response bytes minus legacy response bytes for the same request, as served.
- **M1.** tracemalloc traced memory, after the warm-up and a garbage collection, before and after every one of the 300 requests: each difference at most 64 KiB, and the whole run's difference strictly under 1 MiB.

The completion-interval measurements in the table above stay as approximate planning estimates only.

### Receipt acceptance matrix (R4)

The matrix is frozen in identity-test amendment A1:
- no opt-in header: a byte-identical legacy response;
- an explicit opt-in with the flag off, a missing key or an invalid context: status only, with the business payload unchanged;
- a valid opt-in: an authenticated receipt and status;
- a receipt construction failure: a bounded failure status, with the business payload unchanged;
- the emergency fallback: no receipt and no evidence, and never qualifying;
- no transport response: a failed sync-side record only.

Normal endpoint authentication holds in every case.

These budgets limit only the opt-in path. If a budget fails in the rehearsal, the flag stays off and the design is revised. A budget is never relaxed after the fact.
