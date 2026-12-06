# Commit sheet: today_action_plan 1.14.1 [STATE-PAUSE], and the health check of 6 December

Sunday 6 December 2026, Riyadh. Owner, 19:10: a full review and health check after the state rules of #1199 went
live, looking for any mistake or update still required.

## The health check

| Area | Reading |
|---|---|
| Workflow runs since the merge (59) | all succeeded or were skipped by design |
| Consistency check (18:51) | every check MATCH, except C14 (S-1 gate shown on the Evidence Board as of 5 Dec; S1_Gate reads 6 Dec). The board catches up on its next build. |
| C16 gate rules | MATCH: the main page, the Daily Plan and the Exit Plan's sell note hold a new buy on `weak` only |
| Render | commit `06bcfc06`; `market_gate_hold` = `weak`; `dividend_units` = `enforce` |
| Daily Plan | `TFB_PLAN_STATE` = `enforce`, evidence rule on, upside ranker, keep-size on. Today's plan was cut before the merge and stays frozen; the first plan cut under the new rules is the next day's. |
| Exit Plan 1.12.0 | the state line is read: "in a shock and still falling on 2026-12-04". Nine holdings: seven HOLD, one cash-offer review, one with no rule. |
| BigQuery views 1.42.0 | written; 128 of 128 objects match |
| Broker stops against the plan | three equal, three a little under the plan's stop, one under the price (below) |

## Finding 1, fixed here: the action page contradicted the Exit Plan's state rule

A US holding closed under its first stop on a day the market was in a shock and still falling. Exit Plan 1.12.0 read
HOLD, because the close was above the floor 15 % under the entry. The Today Action Plan's step for a holding at or
under its stop still said: "if <symbol> closes at or under <stop>, its next run asks for the sale". The close had
already happened, and the next run would not ask for the sale.

1.14.1 reads the state rule's pause from the Exit Plan's Why. When it is there, the step says:

- the plan holds the holding under the state rule while it closes above the floor;
- a close at or under the floor, or any other market state, returns the sale;
- a stop working at IBKR still fills.

The step keeps its kind (AT THE STOP), urgency and levels. A holding without the pause reads as in 1.14.0, value for
value. The `[observe]` note of the state rule is not read. Rollback: `TFB_TAP_STOP_UNDER=off` (= 1.11.0) or `git
revert`.

## Finding 2, the owner's setting: the calm-market risk limit of 40 cannot act yet

The Daily Plan takes its candidates from the main page's ALL QUALIFIED table, which holds INVESTABLE names only. The
engine's selection gate on Render (`TFB_SELECTION_GATE` = `enforce`, `TFB_SELECTION_MAX_RISK` = 30) makes every name
with a risk score of 30 or more WATCHLIST before the plan sees it.

`v_signal_history` confirms it: since 28 Nov, 0 INVESTABLE US names have a risk score of 30 or more, on every day.
The plan's limit of 40 in a calm or rising market (daily_plan 1.27.0) therefore never meets a name it would let
through.

The fix is a Render setting, the owner's: `TFB_SELECTION_MAX_RISK` = `40`.

- In a calm or rising market, the names with a risk score of 30 to under 40 reach the plan, which takes them under its
  limit of 40.
- In a falling shock or a weak market, the plan's evidence rule still caps the risk score under 30, so no such name is
  bought. The main page will show those names as INVESTABLE in every state; the Daily Plan is the page that orders.

## Other readings

- The Exit Plan's schedule (`35 5-21 * * *`) did not start its 18:35 Riyadh run. The owner ran it by hand. GitHub
  starts scheduled runs late or not at all under load; the workflow header already says so.
- The Daily Plan cut no pick on 6 Dec (six names in the pipeline).

## Verification

- New: `tests/test_tap_v1141_state_pause.py`, 4 tests with invented symbols. They cover reading the floor (an
  `[observe]` note and a missing Why are not read), the sentence with and without the pause, the step's kind, urgency
  and levels, the switch, and the pins.
- 345 tests in every file that reads the Today Action Plan pass. Two older version pins accept 1.14.1.
