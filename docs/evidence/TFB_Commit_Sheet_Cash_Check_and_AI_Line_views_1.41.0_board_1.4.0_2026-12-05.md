# Commit sheet: cash as the floor, and how much sits on AI - views 1.41.0, markets_board 1.4.0, theme_exposure 1.0.0

Date: Sat 5 Dec 2026, evening, Riyadh. The owner sent two videos at 16:28 to review "and if can take any benfit from
that". The review named two additions, both observe only. This change builds both.

## Why

1. **Cash.** `v_hold_vs_switch` holds each holding against the best other stock of its market, after both trades, and
   never against cash. A US Treasury bill pays a known yield without a stock's risk. A holding whose own forecast pays
   less than the bill over the same days is paid nothing for its risk.
2. **One theme.** TFB limits holdings by sector and never by theme. A chip maker, a data-centre landlord and a maker of
   power equipment sit in three sectors and ride one theme. The second video asked what becomes of the data centres
   and the spending on them if the demand falls short.

## What changes

| File | Change |
|---|---|
| sql/bigquery/153_v_cash_hurdle_eval.sql (new) | Per horizon (1W, 2W, 1M, 3M), the US engine records of `v_outcome_excess` whose forecast was under what the 13-week bill paid over the same days (as of the record's day) against the rest: each group's result less the bill, how often it beat the bill, and the daily gap (days with 3 names or more on each side) with its overlap-adjusted t, both halves and the fixed reading of `v_signal_edge`. |
| sql/bigquery/154_v_hold_vs_cash.sql (new) | Per holding and horizon (1M, 3M, 12M): its own price forecast, the bill over the same days, the dividend it paid over the last year read from its own bars, the margins and a verdict: ABOVE CASH, DIVIDEND COVERS, BELOW CASH, or NO CASH RATE outside the US. |
| scripts/apply_bq_views.py 1.41.0 | The note; no logic change. |
| scripts/markets_board.py 1.4.0 | Section 5b, the cash check: each holding's 3- and 12-month lines side by side (BELOW CASH first), the evidence table, one sentence each for 1 and 3 months, and how to read it. Section 5c, the AI and data-centre line. The switch query also reads each holding's value and currency, for 5c. Until views 1.41.0 are in BigQuery, 5b says so and the page is built all the same. |
| scripts/theme_exposure.py 1.0.0 (new) | Loads and checks the theme map. Gives the groups of a TFB symbol and the exposure of the holdings (their value in SAR, USD at the peg), today's buys and the ready list. Reads the project's theme limit and applies nothing. |
| data/theme_ai_data_centres.json (new) | Every US-listed name of eight IBKR investment themes, as the IBKR stock screener listed them on 5 Dec 2026 (NYSE, NASDAQ, AMEX, ARCA, BATS, TXSE). AI: Artificial Intelligence (59), AI Chips (34), AI Infrastructure (50), Accelerated Computing (38) and AI Inference (50), 100 names in all. Data-centre build-out: Data Centers (54), Data Center Power (53) and Data Center Cooling (32), 114 names. 175 names are in either group. |
| scripts/verify_deployment.py | Pins apply_bq_views 1.41.0, markets_board 1.4.0, theme_exposure 1.0.0. |
| tests | test_bq_views.py case v72 (the two views) and the shifted positions; test_markets_board.py (5b, 5c, the missing-view path, the pieces); test_theme_exposure.py (new); test_forecast_record.py (its view is no longer the last one). |
| ci.yml 1.1.137 | Runs tests/test_theme_exposure.py in the lean job, beside the board's test. |

## The arithmetic

- **The bill.** ^IRX is Yahoo's quote of the 13-week bill's discount rate d, in %. Bought at d, the bill returns
  d x 91/360 / (1 - d x 91/360) over its 91 days. Cash over h days is that return x h / 91. On 4 Dec 2026 (4.218 %)
  that is 1.08 % over 13 weeks, 4.32 % a year (bond-equivalent) and 0.36 % over 30 days.
- **The dividend.** The bar archive carries close and adjusted close (Yahoo). The year's dividends, reinvested, are
  (close / adjusted close a year back) / (close / adjusted close now) - 1. The bars are 358 to 372 days apart, on one
  price basis of `v_bars_clean`. Read like this, the result does not depend on how a provider writes its dividend
  yield. The pages' `dividend_yield_pct` is a fraction for about half of the US rows and a percent for the other half,
  so it is not used. A special dividend of the year counts as if it were paid again.
- **No trade cost.** The sale is paid whether it is made now or at the end of the period.
- **Horizons.** For most names the engine's 1- and 3-month figures are fixed shares (0.18 and 0.42) of its 12-month
  one. The 3- and 12-month lines can therefore read differently, and the page says so.

## What the rule has been worth (read on 5 Dec 2026)

| Horizon | Records under cash | Their result less cash | Beat cash | Records over | Their result less cash | Days with both | Daily gap, t | Reading |
|---|---|---|---|---|---|---|---|---|
| 1M | 210 | -1.82 pp | 40 % | 1,243 | +1.65 pp | 24 | +2.08 pp, t 0.30 (halves +5.95 / -1.80) | thin |
| 3M | 154 | -5.06 pp | 25 % | 572 | -0.99 pp | 17 | +2.92 pp, t 0.18 (halves +5.77 / -0.27) | thin |
| 1W, 2W | 608, 609 | +0.08, -0.15 pp | 46 %, 47 % | 670, 636 | -0.13, -0.05 pp | 0 | - | thin |

Pooled, a forecast under cash has been followed by a worse result, and one under the bill. Day by day the gap changes
sign between the halves, so nothing is proven. The line is a floor of logic: if even the engine's own forecast,
which runs above results, pays less than the bill, the risk is not paid for. It is not yet a tested signal.

## The read of the holdings on 5 Dec (counts only: the repository is public)

The bill is a dollar rate, so only US holdings are read. Eight US holdings were read. At 3 months all eight read ABOVE
CASH. At 12 months seven read ABOVE CASH and one reads BELOW CASH. The one Tadawul holding reads NO CASH RATE. No
holding is in either theme group, and none of the day's five qualified names is (one of them is US-listed; the themes
are read on US listings only). The AI line reads 0 %, against the project's theme limit of 30 % (core/risk_limits.py,
`max_theme_weight_pct`).

## Checks

| Check | Result |
|---|---|
| Both view bodies run in BigQuery as written (rendered by the installer) | 4 evidence rows; 27 holding rows; 31 MB and 728 MB billed |
| tests/test_bq_views.py, test_markets_board.py, test_theme_exposure.py, test_forecast_record.py, test_regime_shadow.py, test_verify_manifest_pins.py, test_hold_vs_switch_rule.py | 175 passed |
| The lean decision-layer job of ci.yml, locally | 6,478 passed, 26 skipped |
| Hand mutants (the peg, the alias, '-' in tickers, the screener counts, group order, the ready dedupe, the age rule, NaN values, the row order, the NO CASH RATE blanks, the buys filter, the limit edge, the missing-view path, the run-log lines; in SQL the 360-day basis, the 7-day rate age, the dividend window and basis, the verdict order and margins, the 3-name days, the US filter, the gap's sign, the proven rule) | 32 of 32 caught (one mutant was equivalent and its dead branch was removed) |

A string escape BigQuery does not read (`''` inside a string) was found when the full body was run, and fixed before
the pins were taken. Case v72 now refuses it in both views.

**Codex review (P2), fixed.** `v_hold_vs_cash` took the newest bill quote of all and accepted it when it was at most
7 days older than the snapshot, so a quote from after the snapshot passed (a negative age). That can happen when the
market archive runs on while the portfolio archive does not. The view now takes the newest quote on or before the
snapshot's date, and only when it is 0 to 7 days old. Case v72 checks both parts. Three mutants were caught: the date
limit removed, the old `<= 7` and `-7 to 7`. The corrected body was run in BigQuery: 27 rows, the quote of 4 Dec
against the snapshot of 5 Dec.

## Owner steps

1. Merge.
2. Nothing to deploy on Render (no backend file changes).
3. Install the views: Actions -> "BigQuery Looker Views" -> Run workflow on main with mode = write. Until then the board
   says the cash views are not in BigQuery yet, and the AI line shows already.
4. Rollback: git revert. The two views can stay or be dropped by hand: only the board reads them.
