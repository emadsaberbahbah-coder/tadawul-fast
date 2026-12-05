# Commit sheet: [DIV-UNITS] dividend yield and payout ratio in one unit

Date: Sun 6 Dec 2026, early morning, Riyadh.

Modules: `core/providers/eodhd_provider.py` 4.20.0 -> 4.21.0, `core/providers/yahoo_fundamentals_provider.py`
6.9.1 -> 6.10.0, `core/providers/yahoo_chart_provider.py` 8.15.1 -> 8.16.0, `core/data_engine_v2.py`
5.166.0 -> 5.167.0. One switch, `TFB_DIVIDEND_UNITS` = off (default) | observe | enforce, read by all four.
Off is byte-identical to the previous versions. The code runs on Render: nothing changes until the owner deploys
it and sets the switch.

## Why

The sheet stores Dividend Yield and Payout Ratio as fractions under a `0.00%` format (the BigQuery view
`v_universe` multiplies by 100). The sources disagree by 100x, so the same name flips between two values from one
day to the next. Checked on the archive (`v_universe`, 23 Nov to 5 Dec 2026) and against the supplier's own example:

| Check | Result |
|---|---|
| EODHD unit | EODHD's fundamentals example (AAPL.US) gives `Highlights.DividendYield` 0.0034, `SplitsDividends.ForwardAnnualDividendYield` 0.0034 and `PayoutRatio` 0.127: fractions. eodhd_provider 4.15.0 read all five yield and payout fields as percent points and divided by 100 (4.18.2 already found the same for the native margins). |
| EODHD rows | KO.US read 0.0226% on EODHD days and 2.21% on Yahoo days. On the 5 Dec snapshot, of the 843 Global_Markets rows filled from the fund cache whose name also had a Yahoo-day value, 783 sat at 1/100 of it. Over the window, on US listings filled by the EODHD fallback or a fund-cache hit, 4,767 values sat at 1/100 and 490 were equal; every other exchange with such rows also had more at 1/100 than equal. |
| Yahoo unit | Yahoo's `dividendYield` arrives in percent points (0.30 means 0.30%); `payoutRatio` and `trailingAnnualDividendYield` are fractions. Both Yahoo providers guess the unit by size (above 1.5: divide by 100), so every yield of 1.5% or less was read 100x too large. |
| Yahoo rows | AAPL.US read 30.00% on Yahoo days (its EODHD value, 0.003, is 0.30%). Yields between 0.30% and 1.5% were nulled by the engine's 0.30 sanitizer ceiling. On the 5 Dec snapshot only 4 of 6,569 Global_Markets equity rows sat between 0.5% and 1.5%. |
| Payout above 150% | About 130 names showed a payout between 1.5% and 15% on both paths with the same value (median 2.33): a payout above 150% read 100x too small by both the EODHD division and the Yahoo size guess. |
| Carry-over | The fund LKG (120 h, Redis L2 when on) and the fund cache (24 h) hand these values on, and scoring reads the yield (the "Dividend income" factor at 3% and above, the dividend sanitizer), so the error reached scores as well as the page. |

## What changes

1. **eodhd_provider 4.21.0.** Yield and payout are published as the supplier gives them (fractions). The value is
   tagged `dividend_units:<field>:eodhd` when it differs from the old reading. The fundamentals cache key gains
   `divo1:` (observe) or `div1:` (enforce).
2. **yahoo_fundamentals_provider 6.10.0.** `dividendYield` / 100 and `payoutRatio` as given, tagged
   `dividend_units:<field>:yahoo` when different. Cache key segment as above (the Redis cache included).
3. **yahoo_chart_provider 8.16.0.** `dividendYield` / 100, else `trailingAnnualDividendYield` as given, tagged
   `dividend_units:dividend_yield:yahoo_chart`. Its quote cache is per process; changing the setting restarts the
   service.
4. **data_engine_v2 5.167.0.**
   - The Yahoo pass and the EODHD fallback carry the providers' tags onto the row for the fields that landed (their
     field filter drops `warnings`).
   - In enforce, a fund-LKG capture is stamped `dividend_contract_version = dividend_units_v1` (memory and Redis L2).
   - A snapshot without the stamp keeps its other fields but withholds `dividend_yield` and `payout_ratio` from the
     cache-first fill and the LKG restore: its unit depends on which provider filled the row, which the snapshot
     does not record, so the value is dropped, never converted. A row that lacked such a field is tagged
     `dividend_units:snapshot_withheld`; when the snapshot could fill nothing else, the provider is asked again.
   - Mode in `/health` `engine_gates.dividend_units` and the `[GUARDS]` boot line (`div_units=`).
5. **Observe** changes no value and stamps nothing: each value the contract would change is tagged with
   `:observe` appended. Values served from a fund-cache hit are counted when their snapshot refreshes (at most 24 h).

All tags avoid the investability gate's conviction words (cap, forecast, target, roi, drop, reject, unresolved).

## Proof

| Check | Result |
|---|---|
| Compile | `py_compile` on the four modules. |
| Zero removals | AST inventory against main: 0 functions or classes removed; added - engine 3, eodhd 3, yahoo_fundamentals 4, yahoo_chart 2. No smart quotes introduced. |
| Off = old code | Dual tree (main vs this branch, same probe, switch unset): the EODHD patch, the Yahoo patch, the chart patch, the engine's EODHD fallback row, the fund-LKG entry, the cache decision, the cache-hit row and the LKG restore are identical apart from timestamps and the provider version strings. |
| New tests | `tests/test_dividend_units_v5167.py`: 45 tests on the real provider classes and the real engine (wires only: EODHD HTTP, yfinance Ticker, the engine's EODHD module, the Redis client). Run 3 times, 45 passed each time. |
| Mutants | 18 hand mutants (observe publishing, a cache segment dropped, the old /100 kept, the size guess kept on payout or chart, tags carried for fields that did not land, the stamp ignored or stamped in observe, the stamp lost in Redis either way, the private marker left on the row, the withheld tag on a row that had the field, a seam without the carry, the carry running when off, a widened vocabulary): 18 of 18 caught. |
| Existing tests | The 154 test files that touch the four modules, the verifier or the env contract: 3,973 passed, 35 skipped, 0 failed. Ten exact version pins moved; `docs/render_env_contract.md` regenerated (one row: `dividend_units` -> `TFB_DIVIDEND_UNITS`). |
| CI | `ci.yml` 1.1.139 runs the new file with the supplier and scoring unit regressions. `scripts/verify_deployment.py` pins the four versions. |

## Owner steps (Render)

1. Merge, then deploy the web service.
2. Set `TFB_DIVIDEND_UNITS=observe` (one ENV change; Render restarts the service).
3. After one sync cycle, read back the count of `dividend_units:*:observe` tags (BigQuery, `v_universe`).
4. Set `TFB_DIVIDEND_UNITS=enforce`. Read-back: KO.US near 2.2% and AAPL.US near 0.3% on every day; no
   `dividend_units:*:observe` tags; `dividend_units:snapshot_withheld` only in the first day.

Rollback: unset the switch (off), or revert the commit.
