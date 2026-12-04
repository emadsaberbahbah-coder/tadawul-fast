# Commit sheet - selection_scenarios 1.0.0 (4 Dec 2026)

## Why
The owner wrote on 4 Dec 2026 at 12:39 Riyadh: in rising markets the system does not select the best investments. He asked for selection criteria built from several scenarios (condition 1 + 2, or 1 + 5, or 8 + 3), and noted that what works in one country, or in one sector, may not work in another.

**Data.** Two years of daily closes (`symbol_bars_daily`, Nov 2024 to Dec 2026): about 500 US and 260 Saudi names. Read one month at a time, 18 scored months per market. Each name is measured against the equal-weighted average of its own market.

**1. The two markets reward opposite recipes** (points a month over the market):

| Recipe | US: all months | US: rising months (8) | Saudi: all months | Saudi: falling months (7) |
|---|---|---|---|---|
| Near the 6-month high, low volatility (the engine's style) | -0.89 | -1.99 | +0.89 | +3.18 |
| 6-month momentum, high volatility | +0.82 | +2.59 | +0.42 | +0.48 |
| Above the 100-day average, high volatility | +0.89 | +3.02 | +0.45 | +0.40 |
| 6-month momentum, pulled back from the high | +1.31 | +2.26 | -0.88 | +1.05 |

The engine prefers low risk and nearness to the high everywhere. That is the Saudi recipe, and in US rallies it costs about 2 points a month. Above the 100-day average with high volatility was ahead in all 8 rising US months.

**2. Learning the recipe did not hold** (from the months before only, applied to the next month):

| Test | US | Saudi |
|---|---|---|
| Recipe chosen from the months before, last 12 months | -0.19 a month (the mix: +0.68) | +0.73 (the mix: +0.79) |
| Recipe learned per sector, within the sector | -0.04 (one default measure: +0.38) | +0.20 (default: +0.49) |
| Switching on market breadth, chosen from the months before (8 recipes, research read) | -1.03 | +0.72 |

In hindsight, sectors differ: in US Technology the trend separated names by +5.16 points a month, and US Consumer Cyclical rewarded the names furthest from their high. Learned from the past, though, the per-sector choice did worse than one measure for the whole market. Two years are too few to tell a sector's real pattern from chance.

**3. An equal mix of recipes, with no prediction, held up:**
- **Saudi** (near the high with low volatility; momentum near the high; momentum with high volatility): +0.73 a month, ahead in 15 of 18 months, +0.79 over the last 12.
- **US** (momentum pulled back from the high; momentum with high volatility): +1.07 a month, ahead in 12 of 18 months, +2.42 in rising months.
- Both mixes were chosen after reading the record, so the months after 4 Dec are the real test.

## What
- **`scripts/selection_scenarios.py` 1.0.0 (new, observe only).** Three SELECT queries over the daily closes, then the `Selection_Scenarios` tab.
  - **Months:** for each market's month end, using only the closes before it:
    - the measures: 6-month momentum (skipping the last month), nearness to the 6-month high, price over the 100-day average, and 60-day volatility, each as a percentile within the market;
    - the next month's result of each name against the market's average;
    - the market's breadth;
    - the average result of the names each recipe picks.
  - **Sectors:** within each sector of 12 or more names, the result of the top and bottom third of five measures.
  - **Today:** for each market's latest full day, the breadth and the names each recipe picks.
  - **The page:**
    - (1) today, per market: breadth and the names of its mix;
    - (2) every recipe and mix: all months, the last 12, and rising, flat and falling months;
    - (3) the recipe learned from the months before, against the mix;
    - (4) per sector: the measure that separated its names and how often it held, plus the per-sector learned recipe against the market default.
  - The whole record is recomputed on every run, so each new month extends it.
- **`.github/workflows/selection_scenarios.yml`** runs after "🔬 BigQuery Symbol Deep Data" and on dispatch (with a dry-run option). The kill switch is `TFB_SELECTION_SCENARIOS`.
- **`tests/test_selection_scenarios.py`**: 10 tests (Q1, P1 ×3, G1, N1 ×4, Y1).
- **Pins and CI:** `verify_deployment.py` pins selection_scenarios 1.0.0; the CI lane is in `ci.yml` 1.1.128.

## Evidence
- **The three queries ran live in BigQuery** exactly as generated (the generated text was compared character for character), read-only. Each reads about 23 MB in 30 to 50 slot-seconds.
  - Months: 215 rows, 18 months per market (May 2025 to Oct 2026). November is not scored because its month has not ended.
  - Sectors: 900 US rows (10 sectors) and 710 Saudi rows (8 sectors).
  - Today (2 Dec): US breadth 32 %, 57 names in the mix; Saudi breadth 21 %, 91 names in the mix.
- **The page logic was run on the researched month and sector data.** It reproduces the figures in the tables above.
- **Review fixes (Codex, three P2 findings):**
  - **The running month is never a month end.** During the last days of a month, its latest full day passed as the month end, and the month before was scored on a partial month. Now only months before the month of the latest close have a month end.
  - **Ranks see every name; the next month only sets the result.** Names without a next-month close (or with a move past 3x) were dropped before the percentiles were taken, so what happened later changed who a recipe picked. The percentiles and sector thirds now rank every name with a full window; a name without a next-month result is left out of the averages only.
  - **Cash is measured against the market.** A month when the learned recipe (or the mix) picked no name counted as 0 points; it is now minus the market's month, as cash is 0 %.
  - All figures in this sheet are from the corrected queries, run live. They moved by at most 0.1 point a month.
- **Hand mutants:** 58 of 58 killed (6 first survived, and the tests were strengthened). Run with `PYTHONDONTWRITEBYTECODE=1`.
- **Checks:** ruff (E9, F63, F7, F82) clean; workflow audit 0 errors; render env contract current; manifest pin tests pass.

## Not covered
- No engine change. The investable list, the gates and the ratings are unchanged. Using a market's mix in the engine (for the US, dropping the low-risk preference) is the owner's decision and would come later, as a gate in observe first.
- Price measures only. The engine's scores are kept by the decision ledger for five weeks only, too short to test by kind of month.
- About 500 US names (the deep-data universe), not the 2,900 of the ledger.
- No commissions or spreads. No hold rule: each month's picks are scored on their own.

## Rollback
Set the repository variable `TFB_SELECTION_SCENARIOS=off`, and nothing is read or written. The page decides nothing.
