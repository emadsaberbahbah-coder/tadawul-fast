# Commit sheet - selection_scenarios 1.1.0 [DAILY-TEST] [ENGINE] (4 Dec 2026)

## Why
On 4 Dec 2026 at 13:29 Riyadh the owner asked to run the plan and see the current results and what would change.

The plan comes from selection_scenarios 1.0.0 (#1166). Each market has its own mix of recipes:
- **US:** 6-month momentum pulled back from the high, plus 6-month momentum with high volatility.
- **Saudi:** near the high with low volatility, plus momentum near the high, plus momentum with high volatility.

Two questions were open:
1. What would change if the engine took the mix?
2. Does the mix hold day by day, and not only at month ends?

### Read live that day (BigQuery, read-only)

**1. The engine holds every one of today's mix names out.** On 2 Dec (the latest closes, and the ledger's latest cut) the mixes held 57 US names and 91 Saudi names. The engine had none of them investable. It had 3 investable US names in all, and no Saudi name.

The first gate that held each mix name:

| Market | First gate (names) |
|---|---|
| US (57) | engine REDUCE 15, engine neutral 14, conservative gate 13, engine SELL 8, selection gate 3, not on the engine's pages 3, STRONG_SELL 1 |
| Saudi (91) | engine neutral 45, engine SELL 19, engine REDUCE 13, conservative gate 5, not on the engine's pages 5, stale price bar 2, AVOID 1, evidence gate 1 |

The US mix names rated REDUCE or SELL carry an average risk score of 66 to 70. The engine's risk preference, not a view of the business, is what holds them back.

**2. The mixes hold day by day.** The test buys the mix every session from May 2025, in equal parts of its recipes (as the monthly read does), and measures each name over the next 5, 10 and 20 sessions against its market's equal-weighted average:

| Market | Days | 5 sessions | 10 sessions | 20 sessions | Days ahead (5 / 10 / 20) |
|---|---|---|---|---|---|
| US | 390 / 385 / 375 | +0.41 | +0.67 | +1.02 | 59 / 64 / 66 % |
| Saudi | 390 / 385 / 376 | +0.15 | +0.33 | +0.68 | 59 / 63 / 69 % |

Over the same US days (a hand read from June 2025), the engine's own style, near the high with low volatility, lagged by -0.22 / -0.39 / -0.69.

These are the days the mixes were chosen on, so they are not a test. Only the days from 4 Dec 2026 on are a real test.

## What
**`scripts/selection_scenarios.py` 1.1.0** (observe only).

- **[DAILY-TEST]** A fourth SELECT query, `sql_daily`, runs on every full session of each market. Each name is ranked by its percentiles of that day, among every name with a full window. The query takes each recipe of the market's mix and its names' result over the next 5, 10 and 20 sessions. The mix's result is the mean of its recipes that picked a name that day: equal parts, as `mix_result` does for the months (Codex on #1167). It is measured against the market's average. Moves past 3x either way are dropped, as in the monthly read. The day's rows are read once.
  - Results are split at `FORWARD_FROM` = 2026-12-04 into two periods: the days the mix was chosen on, and the forward days.
  - Page section 5 shows both periods per market and horizon. The forward rows read "no day has matured yet" until a horizon passes.
  - Nothing is booked. The mix is a fixed rule on past closes, so the same day always picks the same names. A close that is restated later would restate that day.
- **[ENGINE]** `sql_today` now joins each name with the engine's verdict on the ledger's latest cut, one row per name. A name not on the ledger stays in the list (LEFT JOIN).
  - Section 1 shows, per market, how many mix names are investable and which gates hold the rest.
  - Each name in the list has a new column, "The engine says".
  - The run log gives counts only, never a symbol.
- **Unchanged:** the recipes, the mixes, the monthly and sector reads, and sections 2 to 4.
- **`tests/test_selection_scenarios.py`:** 11 tests, including a new P1 test for the daily test. The other tests were extended for the engine join, the page and the log.
- **`scripts/verify_deployment.py`:** the pin is now selection_scenarios 1.1.0. The CI lane is unchanged, because it already runs this test file.

## Evidence
- **The new and changed queries ran live as generated (4 Dec):**
  - `sql_daily` (equal parts): 22 MB, 30 slot-seconds. It returned the six rows in the table above; the market averages and the names a day equal the first, union-weighted version's to the last digit. There are no forward rows yet, because the latest close is 2 Dec.
  - `sql_today` (wrapped to count names by verdict): 38 MB, 48 slot-seconds. The counts by gate matched the hand read exactly: US 57 names and Saudi 91, with the gate counts as in the table.
- **Tests:** 11 passed. Hand mutants: 91 of 91 killed (the 58 from 1.0.0 plus 33 new ones). One survivor (the page built without the daily test) was closed by asserting that a daily-test row reaches the tab.
- **Checks:** ruff (E9, F63, F7, F82) clean; `audit_repository_workflows.py` and `render_env_contract.py --check` pass.

## Not in this version
Nothing reads the page to decide. No rating, gate, plan or order changes.

Before any engine gate could be switched to the mix, the forward rows of section 5 must show it holding on the days after 4 Dec. That decision is the owner's.

## Rollback
Run `git revert`, or set the repository Variable `TFB_SELECTION_SCENARIOS=off`.
