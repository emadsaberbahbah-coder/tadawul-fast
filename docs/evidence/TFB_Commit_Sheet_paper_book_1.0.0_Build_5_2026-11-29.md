# Commit sheet: paper_book 1.0.0 [PAPER-BOOK] (Build 5 of the 28 Nov plan)

Date: 2026-11-29 · Branch `paper-book-29nov` from `main` 1fc0433

## Why

The owner asked on 28 Nov 2026 for at least 5 % a month on the capital, in all cases, or to stop before the losses
grow. The external audit of 28 Nov set the bar: a rule earns money only when it beats doing nothing and the index on
the same cash, after the account's own costs. No page measured that. Build 5 of the plan agreed on 28 Nov.

## What it does

`scripts/paper_book.py` scores four arms that start with the same capital (TFB_PAPER_START_SAR, 80,000 SAR) on the
session before the first plan:

| Arm | What it holds |
|---|---|
| A | The Daily Plan as cut: each PICK with status OPEN, WAIT or EXECUTED, the plan's shares, a DAY limit at the top of its zone on the first US session after the cut, the plan's stop |
| B | The upside arm: the names labelled `[observe] upside arm: N share(s) at P` (daily_plan 1.13.0), N shares, limit P x 1.01, stop 8 % under P |
| C | Doing nothing: the cost-basis ledger's lots active on the start day, in their weights, held |
| D | SPY in whole shares, one commission, held |

- **Fills:** the open when it is at or under the limit and above the stop; else the limit when the session's low
  reached it (never the day's low); else no fill, kept with its reason. An arm keeps 10 % of its value in cash and
  buys fewer shares when short.
- **Exits:** the stop from the session after the fill (the open when it gapped under it), else the close of the
  21st session.
- **Costs and income:** the account's median commission per stock order from `_IBKR_Fills` (1.99 USD today);
  dividends through each name's adjusted-close factor; USD at 3.75.
- **History:** every run copies the `_Daily_Plan` ledger into today's snapshot partition of BigQuery
  `paper_book_plans`, so a plan the 30-day ledger drops is still scored.
- **Page:** `Paper_Book` shows, per arm, the value, the return, the months at 5 % and 8 %, the worst month and the
  largest fall. It does this for the whole book and again from the first upside-arm plan, where all four arms start
  together. It also lists every order of A and B with its result, and the daily values.

Research only: no order, plan, gate or other page changes. The run log prints counts only.

## Files

| File | Change |
|---|---|
| scripts/paper_book.py | new, 1.0.0 |
| .github/workflows/paper_book.yml | new, 1.0.0: after the bars and the index archives on main, and on dispatch |
| tests/test_paper_book.py | new: P1-P9 (invented names only) |
| scripts/verify_deployment.py | pin paper_book 1.0.0 |
| .github/workflows/ci.yml | 1.1.110: the lean lane runs tests/test_paper_book.py after tests/test_forecast_record.py |
| tests/test_forecast_record.py | its ci-version pin accepts 1.1.109 as the history line |

## Evidence

- `pytest tests/test_paper_book.py tests/test_forecast_record.py`: 44 passed.
- Codex P2s on #1119, fixed: the session runs in its order (no close proceeds pay an opening buy; no name bought back before it leaves); no position crosses a v_bars_clean price-basis change; no read that fills a result page is scored (price batches sized by the session count, the plan history read bounded).
- The suites that read ci.yml or the deployment manifest: 1,670 passed, 39 skipped. The only failure was the version
  pin above, which this change updates.
- ruff E9/F63/F7/F82 clean; workflow audit 0 errors, 0 warnings.
- A local dry run on the workbook export of 29 Nov (09:23 Riyadh) with the archive's bars matched the plan rows by
  hand. That covered the fills at the open and at the limit, a stop, names already held, and "not ordered" with the
  plan's own reason.

## Rollback

Repository variable `TFB_PAPER_BOOK=off`, or revert. The table `paper_book_plans` is append-by-partition and read by
nothing else.
