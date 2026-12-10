# Commit sheet: the fundamentals cache is spread over the symbols (data_engine_v2 5.169.0, 10 Dec 2026)

Built on the owner's word of 10 Dec ("no objection to the proposed build") after he asked for the paid-data requests to be cut. Merging, the Render deploy and every setting are the owner's.

## Why

The data provider was asked for more request units a day than its base plan allows, so a larger daily limit is being paid for. Most of the excess is one thing: the fundamentals cache expires for every symbol at once.

## What was measured

From the `[EODHD-QUOTA]` samples in the logs of the 25 sync runs of 2 to 10 Dec, the Render boot line, and the archive's daily page rows.

| UTC day | Sync 03:23Z | Sync 11:14Z | Sync 19:22Z | Highest sample of the day |
|---|---|---|---|---|
| 3 Dec | 46.0k | 19.1k | 22.9k | 98.6k |
| 4 Dec | 27.0k | 48.7k | 19.3k | 103.8k |
| 5 Dec | 29.2k | 26.3k | 43.3k | 107.1k |
| 6 Dec | 18.7k | 32.3k | 47.5k | 107.3k |
| 7 Dec | 19.0k | 20.9k | did not start | 47.0k |
| 8 Dec | 54.8k | 22.4k | 19.0k | 108.0k |
| 9 Dec | 21.3k | 58.8k | 22.0k | 112.7k |

Each sync figure is the difference between the first and the last sample of that run. The base plan allows 100k units a day.

- One sync in each 24 to 32 hours costs about twice the others.
- The boot line reads `fund_cache=enforce`.
- In six daily snapshots of `Global_Markets` (5 to 10 Dec) no cache hit is 24 hours old or more. The window in force is the 24-hour default.
- On the heavy sync of 8 Dec, 3,617 of about 6,570 `Global_Markets` rows carry the fallback's request tag. A fundamentals request costs 10 units, so that is about 36k units. On the plain syncs of 9 and 10 Dec, 272 and 665 rows carry it, and about 4,500 to 5,000 rows are cache hits.
- `Mutual_Funds` (2,422 of 2,423 rows) and `Commodities_FX` (418 of 454) skip the request: the page skip is armed.

So fundamentals requests are roughly 45k of the 100k to 113k units a day. The snapshots a sync captures carry almost the same time. One window later they expire together, and every row with a fundamentals gap spends its request again.

Not read: the provider's per-endpoint usage page, and the Render settings (they are not listed by design).

## What changes

`core/data_engine_v2.py` 5.169.0, tag `[FUND-SPREAD]`:

1. **A snapshot's cache window is spread.** New setting `TFB_EODHD_FUND_CACHE_SPREAD_PCT`, 0 (default, off) to 90. The window of one snapshot is the TTL less a share between 0 and that percent. The share is fixed by the symbol and by the hour its snapshot was captured (crc32).
   - Both workers read the same window for the same snapshot.
   - Symbols captured in one sync come due in different later syncs.
   - A refreshed symbol draws a new share, so the groups do not meet again. A test shows that a share fixed by the symbol alone would pile up again.
2. **The lookup uses that window.** `_fund_cache_lookup` compares the snapshot's age with `_fund_cache_window_s(symbol, capture time)` instead of the bare TTL.
3. **/health shows it.** `surface_gate_states()` reports `fund_cache_ttl_h` and `fund_cache_spread_pct`. `docs/render_env_contract.md` is regenerated.

Bounds: a window is never over the TTL and never under one hour. The spread can only make a snapshot expire earlier. It never serves a snapshot older than the TTL allows. Any failure in the helper yields the TTL.

## What does not change

- With the setting unset or 0, every row is byte-identical to 5.168.0. The lookup test pins a 24-hour window for every symbol.
- The cache-first decision, the negative cache, the page skip, the fill-only whitelist and every tag are 5.150.0's.
- No provider code, no sync code, no workflow besides the test list in `ci.yml`.
- No function removed. Two added (`_fund_cache_spread_pct`, `_fund_cache_window_s`), one constant, one import (`zlib`).

## Expected effect (estimates)

Share of the gap symbols refreshed, simulated on the three daily syncs with the real window function:

| TTL | Spread | Mean a day | Heaviest day | Heaviest single sync |
|---|---|---|---|---|
| 24 h (today) | 0 | 0.73 | 1.00 | 1.00 |
| 72 h | 50% | 0.42 | 0.55 | 0.28 |
| 120 h | 50% | 0.25 | 0.34 | 0.22 |
| 168 h | 50% | 0.19 | 0.27 | 0.14 |

With about 5,300 gap rows at 10 units each, and about 63k units a day that are not fundamentals:

| Setting | Units a day, mean | Heaviest day |
|---|---|---|
| Today | about 108k (measured 99k to 113k) | 113k |
| TTL 72 h, spread 50% | about 85k | about 92k |
| TTL 120 h, spread 50% | about 76k | about 81k |
| TTL 168 h, spread 50% | about 73k | about 77k |

These are estimates. Rows that miss the cache on every sync are not modelled, so the real figures may sit a few thousand higher. Three days of `[EODHD-QUOTA]` lines after arming will settle it.

The cost: a gap fill may be up to the TTL old instead of one day. The fill covers the fields the first provider left empty, such as debt to equity and free cash flow, which change with quarterly reports. Prices are not cached by this path.

## Owner steps (settings and deploy are the owner's)

1. Merge the pull request, then Manual Deploy on Render (auto-deploy is off).
2. On Render, in the service or its `tfb-server` group:
   - `TFB_ENGINE_FUND_LKG_TTL_H` = `168` (the store's life caps the cache window, so it must be the larger of the two)
   - `TFB_EODHD_FUND_CACHE_TTL_H` = `120`
   - `TFB_EODHD_FUND_CACHE_SPREAD_PCT` = `50`
3. Read `/health`: `engine_gates.fund_cache_ttl_h` should be `120.0` and `fund_cache_spread_pct` `50.0`.
4. After three days with the day's highest `[EODHD-QUOTA]` sample under 90k, ask the provider's support to return the daily limit to the base 100k at the next renewal.

Roll back: unset `TFB_EODHD_FUND_CACHE_SPREAD_PCT`, and set the TTL back if wanted. No deploy is needed for that.

The first step alone changes nothing: the default is off.

## Not built, for later

- The `BigQuery` archive holds daily bars for 1,922 symbols; the synced pages hold about 9,700 rows. It cannot replace the provider for the wide pages, so it was not used here.
- About 63k units a day are quotes, history and the hourly jobs. Refreshing `Mutual_Funds` once a day instead of three times would cut that further, but it touches the readiness and coverage rules. It needs its own design.

## Tests

- `tests/test_de_fund_cache_spread_v5169.py`: 17 test functions, 27 cases, invented symbols, no network. It runs with the engine regressions of the full-dependency job (`ci.yml` 1.1.156), with `tests/test_de_fund_cache_first_p154c.py`, whose fixtures it uses.
  - the setting is read as a bounded number; text, negatives and not-a-number read as 0;
  - spread off: one window for every symbol, and the lookup expires at the TTL;
  - the window lies between the spread floor and the TTL, evenly over the range, and scales with the setting;
  - the window is fixed by the symbol and the capture hour, not by case or spaces; a new capture draws a new share;
  - never under one hour, never over the TTL, and the TTL on any bad input;
  - the lookup expires each snapshot at its own window; no setting serves a snapshot older than the TTL;
  - on the sync grid: without the spread every symbol comes due in one sync; with it no sync refreshes more than 30%; a share fixed by the symbol alone piles up again;
  - end to end through the real fallback: a cache hit inside the window, a provider request after it, and the refresh is captured again;
  - /health reports the window in force, capped by the store's life;
  - the version, the pin, the CI entry and the contract row are in place.
- Version pins moved in nine older engine suites and in `scripts/verify_deployment.py`.
- Mutation run: 24 mutants of the changed lines, all killed.
- Whole suite: see the pull request.
