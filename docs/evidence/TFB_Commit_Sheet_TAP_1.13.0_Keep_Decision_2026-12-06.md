# Commit sheet: today_action_plan 1.13.0 [KEEP-DECISION]

Sunday 6 December 2026, Riyadh. Owner request of 09:25: a full review and health check of the project.

## What was wrong

The Today Action Plan gives one final decision per stock. For a holding the Exit Plan sells, that decision read SELL
on every run, except the first runs of each morning, where it read HOLD:

| Run (Riyadh) | Final decision | Reason shown |
|---|---|---|
| 5 Dec 07:22 | HOLD | Exit_Plan is 4.9 h old |
| 6 Dec 07:22 | HOLD | Exit_Plan is 5.9 h old |
| 6 Dec 07:32 and 08:22 | HOLD | the newest capture is 31 h / 32 h old (limit 30 h) |
| every other run of the two days | SELL | - |

Source: the page's own archive (BigQuery table `today_action_plan`, rows of type `final`).

Nothing had traded in those hours. The Exit Plan does not run between 00:35 and 07:30 Riyadh, and no broker capture
is taken on a Saturday. A page built inside the window copied the HOLD (the v2 Top 10 page of 6 Dec 08:41 showed no
sale).

## What changed

For a US-listed holding whose Exit Plan action is SELL or TAKE PROFIT, a source that is only old keeps the decision:

- Final decision: SELL, with the words "... - after verifying it at IBKR: <what is old>".
- The step keeps its VERIFY chip and the control status VERIFY, and is listed with the sales.
- No instruction to place or change an order is given until the sources are current.

"Only old" means the US market cannot have moved what the source said:

1. An old Exit_Plan page with a known build time, and no US session close since it was built.
2. A capture that exists but is older than `TFB_TAP_IBKR_MAX_AGE_H`, and no part of a regular US session since.

Everything else reads HOLD - Verify, as in 1.12.1: a page whose time is unknown, a close or a session since the old
source, no capture, a holding absent from the capture, a quantity that differs, a holding listed outside the US, a
manual sale under a cash offer, and every action that is not a sale.

## Switch and rollback

- `TFB_TAP_KEEP_DECISION` = `on` (default) | `off` (= 1.12.1). A repository variable; no Render change.
- Rollback: set the variable to `off`.

## Verification

- New tests: `tests/test_tap_v1130_keep_decision.py`, 8 tests, invented symbols; three identical runs.
- Hand mutants: 28 of 28 caught.
- 2,465 tests passed in the 105 test files that touch the plan, the verifier or the CI file.
- AST: no function removed; five added (`keep_decision_on`, `kept_sale`, `kept_sale_text`, `custody_differs`,
  `us_traded_between`).
- Pins moved: `verify_deployment` and one test to 1.13.0; workflow header 1.11.0; ci.yml 1.1.140.

## Review

Codex P2 on #1194, confirmed and fixed: with an old Exit_Plan page the custody checks did not run, so a holding a
current capture showed absent, or at another quantity, would have kept the sale at the plan's quantity. A capture
that was read and disagrees with the book is never "only old": it reads HOLD - Verify.

## Limits

- Session hours come from `consistency_check.SESSIONS`: a US holiday counts as a session, so the answer errs toward
  HOLD on that day.
- The VERIFY steps of the first morning runs remain. The decision no longer changes; the instruction still waits
  for current sources.
