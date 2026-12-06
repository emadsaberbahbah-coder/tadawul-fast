# Commit sheet: today_action_plan 1.14.0 [OWNER-HOLD]

Sunday 6 December 2026, Riyadh. Owner request of 10:48: build the five improvements of the morning review. This is
improvement 3, "hold by the owner's decision": a recorded choice with its reason and a review date, measured
afterwards.

## What was wrong

A holding the Exit Plan sells reads SELL on the Today Action Plan on every run. An owner who chooses to keep it had
nowhere to say so:

- the page asked for the sale every hour;
- every page that reads Final_Decisions repeated it;
- the choice, its reason and its outcome were recorded nowhere.

## What changed

The owner writes one row in a new workbook tab, `Owner_Decisions`. The first live run creates the tab, with its
header only, when it is missing.

| Symbol | Decision | Reason | Decided On | Review By | Price At Decision |
|---|---|---|---|---|---|
| KD1.US | HOLD | waiting for the earnings call | 2026-11-10 | 2026-11-20 | 64.00 |

The newest HOLD row of a symbol applies when the holding's final decision would be the Exit Plan's sale (SELL or TAKE
PROFIT, including a 1.13.0 kept sale). The final decision is then HOLD, with "Owner" as the rule of record, while:

- the row was decided on or before today (Riyadh), and today is on or before its review date. The review date is the
  Review By date, at most `TFB_TAP_OWNER_HOLD_MAX_DAYS` (14) days after Decided On; an empty Review By reads that
  limit;
- the loss from the entry stays under `TFB_TAP_OWNER_HOLD_MAX_LOSS_PCT` (15%). At that loss the hold ends and the sale
  is the decision again, whatever the row says.

On the page:

- The step chip reads OWNER HOLD: "Hold KD1.US by your decision of <date>, until <date>: <reason>. The Exit Plan
  reads SELL - its sale is set aside until then. Keep a stop working at IBKR at or above <entry less 15%>: at a loss
  of 15% the hold ends and the sale returns."
- The Why measures the choice: "since the decision of <date>: <price at decision> -> <last> (<change> against
  selling then)". When no price was written, it says so.
- The plan archive keeps each run's final rows with source "Owner", so the result can be read afterwards from the
  BigQuery table `today_action_plan`.
- A hold that has ended reads SELL again, and the Why says why: the date passed, or the loss limit was reached.

Untouched: a sale that is not the decision anyway. That is a holding to verify for another reason, one sold at the
broker, or a cash offer's manual sale. Nothing places, changes or cancels an order. The Exit_Plan page still shows its
own rule's SELL.

The run log gives counts only ("owner decisions (on): read · 1 row(s), 0 ignored · 1 hold(s) in force, 0 ended, 0
past the loss limit").

## Switch and rollback

- `TFB_TAP_OWNER_HOLD` = `on` (default; nothing changes until the owner writes a row) | `observe` (the decision stays
  the sale; the row is named in the Why) | `off` (= 1.13.0; the tab is neither read nor created).
- `TFB_TAP_OWNER_HOLD_MAX_DAYS` (14; 1-60) and `TFB_TAP_OWNER_HOLD_MAX_LOSS_PCT` (15; 1-80).
- All three are repository variables, passed by `.github/workflows/today_action_plan.yml` (header 1.12.0). There is
  no Render change.
- Rollback: set `TFB_TAP_OWNER_HOLD` to `off`, or delete the row.

## Verification

- New tests: `tests/test_tap_v1140_owner_hold.py`, 9 tests, using invented symbols. They cover:
  - reading the tab;
  - the state rules (dates, cap, loss limit, not-a-sale cases);
  - the exact words;
  - ended, lapsed and observe rows;
  - `build()`;
  - the full run, checking the page chip, Final_Decisions, the archive row and the log;
  - tab creation (once, header only, never over an existing tab, never in a dry run);
  - off = 1.13.0;
  - the workflow and pins.
- Hand mutants: 33 of 33 caught. Five survived the first pass. Four got new tests; the fifth was a redundant
  condition, which was removed.
- 165 Today Action Plan tests and 179 tests in the other files that read it pass.
- Pins moved: `verify_deployment` to 1.14.0; two older test pins accept 1.14.0.

## Limits

- One decision per symbol: the newest row wins. To end a hold early, delete the row or write a later row with
  another decision (for example SELL); a later row that is not HOLD ends the hold (Codex P2 on #1198: the first
  version dropped such a row before choosing the newest, so the earlier hold stayed).
- The measurement shown is against the price written in the row. The archive keeps every run for a later review
  across holds.
