# Commit sheet: today_action_plan 1.10.0 [ORDER-SIZE] [PRE-CUT] and daily_plan 1.15.0 [EXDIV-SHIFT]

Date: Mon 30 Nov 2026, morning, Riyadh.

Owner's request (09:12): a deep review of each page, a health check, and today's plan with the pending updates that
were planned for today. This builds fixes 1, 2 and 5 of that review (the Python part). The Apps Script part (fixes 3
and 4) is a separate PR.

## Why

**1. A working buy bigger than today's plan was not flagged.** On Sunday the plan had two picks of about 10,700 SAR
each. Their DAY buys were queued at IBKR for Monday's session. Monday's cut (07:45) kept both and added a third, so
each pick was now about 7,100 SAR. The Today Action Plan:

- said "The buy order is working at IBKR: <n> shares", with the plan's smaller size beside it;
- counted the bigger orders in the cash;
- showed 2 % cash left after the three buys.

Nothing on the page asked for the orders to be cut to the plan's size.

**2. Before the morning cut, a pick that is already queued read DO NOT BUY.** Between midnight and the cut, the page
has no plan for the day. A name that was an OPEN pick of the last plan, and that a Top 10 page sizes, read "DO NOT BUY
...: no plan has been cut today". That included Sunday night, when the pick's order was already queued for Monday.

**5. A pick on its ex-dividend day kept the levels of the day before.** The 07:45 cut picked a name whose ex-dividend
date was that day. Its entry, zone and stop were set on Friday's close, before the dividend. The price opens lower by
the dividend, so every level sat too high by that amount. The 3-day gate holds a name only for a dividend of 2 % or
more, and the withholding gate only when buying before the ex-date. Neither moves the levels.

## What

### today_action_plan 1.10.0

**[ORDER-SIZE].** A working buy (not a stale day order) for at least one share more than the plan's size is one step,
kind REDUCE ORDER:

> Reduce the buy order for <SYM> at IBKR from <n> to <plan> shares - today's plan size (the limit <x> stays). After it
> fills, place the stop at <stop>.

- The step's cash counts the plan's shares at the order's own limit.
- Section C reads REDUCE ORDER, and the order status names the plan's size.
- A smaller working order is unchanged: it is a commitment the plan covers.
- `TFB_TAP_ORDER_SIZE` = on (default) | off (= 1.9.0).

**[PRE-CUT].** Before the day's cut, a name that was an OPEN pick of the last plan reads WAIT FOR TODAY'S CUT, level
soft, with no DO NOT BUY step:

> it was an OPEN pick of the plan of <date>; today's plan is cut from 07:20 Riyadh - an order already queued at IBKR
> stays until the cut keeps or drops it.

- If only such names are open, the day tile reads WAITING FOR THE CUT.
- Any other sized name still reads DO NOT BUY.
- `TFB_TAP_PRECUT` = on (default) | off (= 1.9.0).

### daily_plan 1.15.0

**[EXDIV-SHIFT].** The plan's session is each listing's first session on or after the plan day: the session the
plan's orders are for.

- A US listing trades Monday to Friday: 0 days on a weekday, 1 on Sunday, 2 on Saturday.
- A Tadawul listing trades Sunday to Thursday: 0 days Sunday to Thursday, 2 on Friday, 1 on Saturday.

When a pick's ex-dividend date falls from the plan day to that session:

- Buying in that session is after the ex-date, so the 3-day and withholding gates no longer hold the pick.
- If the pick's price is from before that session opened (09:30 New York, 10:00 Riyadh), the entry, zone, stop and
  targets are set on the price less the dividend. The shares are sized on that lowered entry. The pick reads
  "ex-dividend on the plan's session: levels set on <price> less the <amount> dividend".
- If the price is from after the open, it already excludes the dividend. The levels stay, and the pick says so.
- The price's time is its source row's sync time, or the cut's time when the row has none.

The hourly status refresh compares the quote with the zone. A quote taken before that open still carries the dividend,
so the refresh lowers it by the dividend first. Its status line says so: "(<price> before the <amount> dividend)".

When the amount is not on Dividend_Events, the levels stay and the pick reads:

> [check] ex-dividend on the plan's session: the amount is not on the calendar - lower the zone and stop by the
> dividend

`TFB_PLAN_EXDIV_SHIFT` = on (default) | off (= 1.14.0).

Codex review on #1126 raised two P2 findings, and both are fixed in this PR:

- A Tadawul pick used the US week.
- A late cut on a price from after the open took the dividend off twice.

### Workflows

- `today_action_plan.yml` 1.7.0 passes `TFB_TAP_ORDER_SIZE` and `TFB_TAP_PRECUT`, with default `on`.
- `daily_plan.yml` 1.12.0 passes `TFB_PLAN_EXDIV_SHIFT`, with default `on`.
- `verify_deployment.py` pins today_action_plan 1.10.0 and daily_plan 1.15.0.

## Files

| File | Change |
|---|---|
| scripts/today_action_plan.py | 1.9.0 -> 1.10.0 |
| scripts/daily_plan.py | 1.14.0 -> 1.15.0 |
| .github/workflows/today_action_plan.yml | 1.7.0: two Variables |
| .github/workflows/daily_plan.yml | 1.12.0: one Variable |
| scripts/verify_deployment.py | the two version pins |
| tests/test_tap_v1100_order_size.py | new: O1-O4, 10 tests |
| tests/test_daily_plan_v1150_exdiv_shift.py | new: X1-X6, sizing, workflow mapping, 11 tests |
| tests/test_today_action_plan.py | version pins 1.10.0 |
| tests/test_daily_plan.py | test_h4 pins `TFB_PLAN_EXDIV_SHIFT=off` (it tests the 1.14.0 ex-date path) |

## Evidence

- The two new suites pass: 21 tests.
- Hand mutants: 6 of 6 killed on each module, and 6 more on the Codex fixes (one market for all, no time check,
  the cut's time only, the refresh on the US week, a wrong Tadawul open, the gate on the fixed offset).
- The full `pytest` suite passes locally. The figures are in the PR body.

## Deploy

No deploy step. Both scripts run from GitHub Actions on main. The Daily Plan runs from 07:20 Riyadh. The Today Action
Plan runs after each Daily Plan and Exit Plan run, and on the hourly page-refresh dispatch. No ENV or Variable change is needed: the defaults are `on`. To fall back, the owner sets
the Variable to `off`.
