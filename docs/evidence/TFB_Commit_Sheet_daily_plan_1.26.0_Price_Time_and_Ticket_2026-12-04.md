# Commit sheet: daily_plan 1.26.0 [QUOTE-FUTURE] [TICKET]: no OPEN pick on a price from the future or a broken ticket

Date: Fri 4 Dec 2026, evening, Riyadh.

Owner's message (19:37, in Arabic) passed on an outside audit of the decision path. Its first recommendation: fix
the validity of the buy ticket and the correctness of the price time before raising any risk limit or changing the
selection weights. This sheet covers the price time (audit item T02) and the ticket at its source (T01). The Today
Action Plan side is today_action_plan 1.11.0 (#1171).

## Why

Reproduced on main (`a66b603c`):

| Case | 1.25.0 | Cause |
|---|---|---|
| quote time 24 h after the run | OPEN | age = now - quote time = -24 h; only "age > limit" was tested |
| no quote time | CHECK | (1.9.1, correct) |
| quote 97 h old | CHECK | (1.5.0, correct) |
| "2026-12-04 16:00 +03:00" | 16:00 UTC | parse_utc read 19 characters and called them UTC |
| ledger row with a blank stop | OPEN | the refresh turned the blank into 0.0 |

The opportunity builder refuses the same future quote ("quote as-of is in the future", 60 s tolerance). The suite's
own live-price test fed a quote dated 15:00 Riyadh to a run at 11:00 Riyadh, and 1.25.0 used it.

## What

- **[QUOTE-FUTURE]** A quote time more than `TFB_PLAN_QUOTE_FUTURE_MIN` minutes after the run reads CHECK. The
  default is 5 minutes (range 0-60; 0 turns the check off). The reason reads "the price X is dated <n> after this
  run (clock tolerance 5 min): not a known quote". Such a price can neither open nor invalidate the pick, the same as
  a price past the age limit. The tolerance covers two clocks: the sync service's and the runner's.
- **parse_utc** honours a trailing `Z`, `+HH:MM`, `-HH:MM` or `+HHMM` (a fraction of a second is skipped). A time
  without one is UTC, as before.
- **[TICKET]** With `TFB_PLAN_TICKET` = on (default) | off, a pick reads CHECK with "the ticket is not whole: <each
  fault>" when its ledger row has any of these faults:
  - the shares are not a positive number;
  - a limit or the stop is missing or not above zero;
  - the range is inverted;
  - the stop is not under the lower limit.

  The check comes after EXECUTED and an earnings invalidation, and before any price test.

Unchanged: the cut, the picks, their sizes and levels. A whole ticket, and a quote time at or before the run, read
exactly as 1.25.0.

Not changed here: the page price still carries the source row's sync time (`Last Updated (UTC)`), not a trade time.
The sheet has no trade-time column; the engine keeps the provider's bar time (`price_bar_ts`) as an internal field.
Separating the two on the page needs a new column, which is a separate change.

## Files

| File | Change |
|---|---|
| scripts/daily_plan.py | 1.25.0 -> 1.26.0 |
| .github/workflows/daily_plan.yml | 1.22.0 -> 1.23.0: `TFB_PLAN_TICKET`, `TFB_PLAN_QUOTE_FUTURE_MIN` |
| scripts/verify_deployment.py | the version pin |
| .github/workflows/ci.yml | the new test file in the lean lane |
| tests/test_daily_plan_v1260_price_time.py | new: P1-P6, 29 tests |
| tests/test_daily_plan.py | the live-price test's quote moved before the run |
| tests/test_daily_plan_v1250_cost.py | version checks accept 1.26.0 |

## Evidence

- `tests/test_daily_plan_v1260_price_time.py`: 29 passed.
- Every suite that imports the plan: 552 passed.
- Hand mutants: 18 of 18 killed.
- ruff (E9, F63, F7, F82): clean. Workflow audit: 0 errors, 0 warnings.

## Deploy

No deploy step. The script runs from GitHub Actions on main. No variable needs setting. The rollback is
`TFB_PLAN_TICKET=off` and `TFB_PLAN_QUOTE_FUTURE_MIN=0`.
