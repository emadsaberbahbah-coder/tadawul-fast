# Commit sheet: daily_plan 1.30.0 [SECTOR-DAY] + workflow 1.27.0: one name a sector a day, two with holdings, an analyst upside of 30 %

Date: Mon 7 Dec 2026, afternoon, Riyadh.

Owner's message (15:06, in Arabic): apply every required and proposed update to the live system now, measure, and
correct the live system where it is wrong, because time matters; no purchase or sale without a review first, even
where the system says otherwise.

This sheet covers the two rules of the afternoon's review that hold names back. They are live with the merge. The
two rules that add names (a rebound list in a falling market, a trend list in a calm one) need a new source of
candidates in the Daily Plan and follow in their own change.

## Why

The review read the buy list of 1 Sep to 4 Dec 2026 back through the rules in force:

- the candidates are the engine's archived INVESTABLE buy calls recorded before 09:00 Riyadh;
- the market state is the one of the day before;
- a DAY limit at the last close, the Exit Plan's stops and targets on dividend-adjusted bars;
- commissions and the 30 % dividend tax are charged;
- the book starts at the account's size.

| Lots the rules would have filled | Lots | Made money | Mean a lot |
|---|---|---|---|
| analyst upside 15 to 30 % | 100 | 33 % | -2.7 % |
| analyst upside 30 % or more (one name under a cash offer left out) | 33 | 55 % | +0.6 % |
| Financials, every upside | 72 (21 names) | 22 % | -4.3 % |

Financials were 72 of 156 lots. The day's sector cap of two and the limit of three with holdings still let one sector
fill the book.

| The book, 1 Sep to 4 Dec | Result | Trades | Invested on average | Deepest fall |
|---|---|---|---|---|
| rules in force (1.29.0) | -0.7 % | 22 | 60 % | -3.8 % |
| upside 30 % or more | +3.1 % | 14 | | |
| one name a sector a day, two with holdings | +0.1 % | | | |
| both | **+4.3 %** | 11 | 36 % | -1.9 % |
| both, without the name under the cash offer | +2.0 % | | | |
| the S&P 500 fund | -4.8 % | | | -11.5 % |

Limits of the reading: one falling quarter, read back on the same data the rules were drawn from. The gain comes from
the trades not made (11 against 22), so the book holds more cash. The weekly review measures the rules forward.

## What

- **[SECTOR-DAY]** `TFB_PLAN_SECTOR_DAY_MAX` = 0 (the code's default) | n (0 to 20).
  - 0 keeps the board's own "T10: Max Per Sector", value for value 1.29.0.
  - With n above 0, the day's sector cap is the smaller of the board's cap and n, never under 1.
  - A name the cap holds waits in the pipeline with "sector cap (<sector> already has <n>)", as before.
  - New pure helper `sector_day_cap(board_value, knob)`; `run_once` passes its result to `decide` as `mps`.
- **The run log states the limits of each cut** on one line, from the new pure helper `rules_line`:
  `rules in force: evidence rule on (analyst upside 30% or more) | one sector: 1 a day, 2 with holdings`.
  It carries limits only: no name and no amount. The risk limit stays on the state line, which follows the market.
- **Workflow `daily_plan.yml` 1.27.0** (defaults only):
  - `TFB_PLAN_SECTOR_DAY_MAX` 1 (new);
  - `TFB_PLAN_SECTOR_HELD_MAX` 2 (was 3);
  - `TFB_PLAN_EV_UPSIDE_MIN` 30 (was 15). A name under it waits with "needs upside +30% or more".
- `verify_deployment` pin: `daily_plan` 1.30.0.
- ci.yml 1.1.145: `tests/test_daily_plan_v1300_sector_day.py` after the v1290 file.
- Older test files accept the new version and the new workflow default.

## Not changed

- The engine's selection gate on Render (upside 15, risk under 40): the main page can still list a name at 15 to 30 %
  that the plan holds. The plan states the reason beside the name.
- The state rule (1.27.0 to 1.29.0), the stop match (1.28.0), the cash floor, the size and every Exit Plan level.
- `TFB_PLAN_CONFIRM` and `TFB_PLAN_GROUP_CAP` stay as they are.

## Owner's side

- **Repository Variables.** A Variable set earlier wins over the workflow's default. If `TFB_PLAN_EV_UPSIDE_MIN` or
  `TFB_PLAN_SECTOR_HELD_MAX` exists as a Variable, the new default does not apply until the Variable is changed or
  removed. The run log's "rules in force" line shows the values each cut used.
- **Rollback:** Variables `TFB_PLAN_SECTOR_DAY_MAX=0`, `TFB_PLAN_SECTOR_HELD_MAX=3`, `TFB_PLAN_EV_UPSIDE_MIN=15`.
- No Render change, no ENV change on Render, no order.

## Tests

`tests/test_daily_plan_v1300_sector_day.py` (5 cases):

- H1 `sector_day_cap`: board 2 and knob 0, 1, 3; a blank or unreadable board (2); never under 1.
- H2 the knob: 0 by default, read from `TFB_PLAN_SECTOR_DAY_MAX`, an unreadable value is 0.
- H3 `decide` with a cap of 2 picks two names of one sector; with a cap of 1 the second waits and the next sector's
  name takes its seat.
- H4 the evidence rule at 15 and at 30 on the same names: at 30 only the name at +44 % is picked.
- H5 the source line in `run_once`, the "rules in force" line, the workflow's three defaults and its version, the
  pin and the CI list.

Run with the files they touch (`test_daily_plan.py`, the v1250 to v1290 files, `test_verify_manifest_pins.py`,
`test_consistency_check.py`): 162 passed. The other suites that read `daily_plan.yml` (`test_bq_views.py`,
`test_exit_plan.py`, `test_forecast_record.py`, `test_ipo_watch.py`, `test_markets_board.py`, `test_rebound_watch.py`,
`test_today_action_plan.py`): 262 passed.

## Read-back after the merge

- The next 🗓️ Daily Plan run log: `rules in force: evidence rule on (analyst upside 30% or more) | one sector: 1 a
  day, 2 with holdings`. Any other figure there means a repository Variable is set.
- Weekly: the names the two rules held against the names picked, over the following one and two weeks.
