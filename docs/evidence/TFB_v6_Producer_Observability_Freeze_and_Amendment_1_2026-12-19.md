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
| T1 | Receipts off: no opt-in header, or the server flag off, or no key | No added work beyond one header lookup; the response is byte-identical | Identity tests I1 and I2 (registered tests); a micro-benchmark of the off path: under 0.1 ms per request |
| T2 | Receipts on: added server time per 25-symbol batch | p95 at most 250 ms (about 2% of the baseline p95), mean at most 150 ms | CI micro-benchmark on a synthetic 25-row, 115-column page with scoring captures: build, canonicalize and sign at p95 at most 60 ms on the CI runner. In production, paired router `duration_ms` in the rehearsal |
| T3 | Receipts on: a full market sync | At most 90 s added over the about 260 market requests; no timeout or partial-publication decision changes | Rehearsal: the sync's own timings and decisions, compared with an off run |
| M1 | Receipts on: memory per request | Extra traced allocation at peak at most 8 MiB per request (tracemalloc); retained after the response at most 64 KiB per request | CI: tracemalloc snapshots around 300 consecutive opt-in requests on the synthetic page; retained growth under 1 MiB in total |
| M2 | Provenance stamping on (a separate research flag; see the PR1 design) | At most 2 KiB per stamped cached row; RSS growth at most 16 MiB over a full sync | CI: the size of the stamp at its largest; rehearsal: Render `memory_usage` |
| M3 | Receipt size | At most 512 KiB of response body per 25-row batch | CI: the synthetic page at its largest; rehearsal: counters |
| C1 | Provider activity | Unchanged: no extra provider call, retry, cache miss or quota use | Identity test I5 (call counters equal, on against off) |

These budgets limit only the opt-in path. With receipts off the code path is the current one, and the identity tests are the proof of that.

If a budget fails in the rehearsal, the flag stays off and the design is revised. A budget is never relaxed after the fact.
