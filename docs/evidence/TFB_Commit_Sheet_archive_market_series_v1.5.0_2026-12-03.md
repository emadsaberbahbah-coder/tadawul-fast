# TFB Commit Sheet — archive_market_series 1.5.0 (India, South Korea and Taiwan in the market archive)

Date: 2026-12-03 (Thursday) · Lane: GitHub Actions (🌍 BigQuery Market Series, nightly) · No new gate: the series ride `TFB_BQ_MARKETS` · No Render change · No workbook write · Nothing reads the new series yet.

## Why
Owner, 3 Dec 2026 at 17:44 Riyadh (in Arabic): some markets rise while others do not, Japan, and India now against the US; does the system see that, and could it add those markets, with the currency and the costs counted, after a simulation first?

What stood before this change:
- The universe holds 188 Japanese, 76 Indian, 49 Korean and 45 Taiwanese names (Global_Markets, 3 Dec). None is investable.
- The market archive held Japan (^N225, EWJ) but no index or fund of India, South Korea or Taiwan. No page could read those markets' trend against the US.

## What
`scripts/archive_market_series.py` 1.5.0 adds six series in a new region "Asia-Pacific", the name `v_universe` already gives these markets:

| id | Symbol | Series | Currency |
|---|---|---|---|
| 16 | ^NSEI | Nifty 50 | INR |
| 17 | ^KS11 | KOSPI | KRW |
| 18 | ^TWII | Taiwan Weighted (TAIEX) | TWD |
| 34 | INDA | India ETF | USD |
| 35 | EWY | South Korea ETF | USD |
| 36 | EWT | Taiwan ETF | USD |

The funds are what an account here would buy: they trade in dollars on US exchanges, so no currency conversion is needed, and the currency move is inside the fund's price. Each nightly run loads 1,100 days per series, so the new series fill three years on their first run. `scripts/verify_deployment.py` pins 1.5.0.

## The simulation behind it (read on 3 Dec, not part of the code)
Seven country funds (SPY, INDA, EWJ, VGK, MCHI, EWY, EWT), monthly closes from the broker (IBKR, prices only, dividends left out), January 2023 to November 2026, 47 months, 0.15% per side for commission and spread:

| Rule | Total | Worst fall | Months ahead of SPY |
|---|---|---|---|
| Hold SPY | +91.4% | -8.6% | — |
| All seven, equal | +75.8% | -10.7% | 22 of 47 |
| Strongest by 6 months | +122.9% | -28.1% | 16 of 47 |
| Two strongest by 6 months | +113.0% | -21.3% | 22 of 47 |
| Strongest by 12 months, else SPY | +153.8% | -29.7% | 16 of 47 |

In the first half (January 2023 to November 2024) every rotation rule trailed SPY (+57.6%): between -19.1% and +33.8%. The gain of the whole period came from one episode, South Korea in 2025-2026. That is not a basis for switching countries with real money; it is the reason to measure the markets every day from now on, which needs them in the archive first.

## Evidence
- `tests/test_archive_market_series.py`: the pinned ids (81 series), and the six new ones with their country, kind and currency; `tests/test_bq_views.py` (the region names match the views), `tests/test_verify_manifest_pins.py`, `tests/test_markets_board.py`: 104 passed.
- Hand mutants: 10 of 10 killed.
- `ruff --select E9,F63,F7,F82`: clean. Workflow audit: 0 errors, 0 warnings.

## Not covered
- **The six symbols could not be read from Yahoo here** (the site refuses this environment). A series that cannot be read makes the nightly run exit 1, which would hold the jobs chained after it. So after the merge, before the next nightly run: dispatch "🌍 BigQuery Market Series" on main with write unticked and symbols `^NSEI,^KS11,^TWII,INDA,EWY,EWT`. If one fails, it is removed in a follow-up before night.
- Nothing reads the new series: the Markets_Board, the market condition view and a paper country arm are separate changes.
- Seasonality is not addressed: three years of archive hold three observations of each calendar month.

## Rollback
`git revert`. The six partitions can stay; nothing reads them.
