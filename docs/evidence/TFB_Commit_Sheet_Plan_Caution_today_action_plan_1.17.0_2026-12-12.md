# Commit sheet: the buy line says what the plan's checks under test say (today_action_plan 1.17.0, 12 Dec 2026)

Built at the owner's word of 12 December 2026, 00:23 Riyadh: learn from the buy of 10 December, analyse it, and adopt what is needed. The analysis is in the owner's private folder ("TFB Lesson review 2026-12-12"). This is the part of it that could be adopted at once, because it changes no pick.

## Why

On 10 December the Daily Plan listed one pick. Its row carried three notes written by checks that are under test (observe):

- the confirmation check: qualified on 0 of the last 2 market sessions, "would wait";
- the commission check: the round-trip commission was over the plan's limit for a ticket of that size, "would wait";
- the readiness line: NOT READY.

A check under test does not hold a name, so the plan listed the buy. That is how observe is meant to work. The fault was in the next page. The Today Action Plan wrote the order as "Buy N SYM with a limit between A and B; place the stop at S." and put the plan's notes at the end of the Why cell, after about twenty others. The Final Decision cell, which the main page, both v2 pages and the plan of record show, carried the order sentence alone. Nobody was shown the three notes where the order is read, and the buy was made.

The review of the record that followed found that two of the three notes are worth reading before a buy: calls that had already stood for two or more days did better against the market than first-day calls in every cut tried, and the commission on a small ticket is arithmetic. Whether those checks should bind is the owner's switch and is not part of this change.

## What changes

**`scripts/today_action_plan.py` 1.16.1 -> 1.17.0 `[PLAN-CAUTION]`.**

- New `plan_cautions(labels)` (pure). It reads the notes of a pick's plan row and returns one short clause for each note of a check under test that says "would wait", and for the readiness line when it says NOT READY, in the plan's order:
  - the confirmation note: `not confirmed (qualified on k of the last N market session(s))`;
  - the commission note, in either of the plan's wordings that carry figures: `round-trip commission x% of the ticket (limit y%)`; in its other wordings: `the plan's cost check would wait`;
  - the readiness line: `readiness NOT READY`, with `(no target above the price)` or `(its analyst target is a copy from an earlier sync)` when that is its reason;
  - any other check's wait note (group limit, group cap, seat wait, keep-size) in the plan's own words.
  - A note that says neither is not a caution: READY, a size the cost rule would give, the rank, the market's state, the evidence rule's result.
- The buy step of a pick whose row carries one opens with it: "Before buying SYM: the plan's checks under test say wait or not ready - <clauses>. They do not bind, so the buy stays listed and the decision is yours. Then: Buy N SYM with a limit between A and B; place the stop at S." The order sentence after "Then:" is the 1.16.1 sentence, character for character.
- Its Levels cell ends "· checks under test: wait or not ready".
- An order already at IBKR for such a pick, working or larger than the plan, ends with "The plan's checks under test say wait or not ready: <clauses>. They do not bind - the decision to keep the order is yours."
- The Final Decision cell carries a step word for word (it has since #1000), so the notes travel with the order to every page that shows it. A pick's own decision sentence, used where it has no step, opens with "Checks under test say wait or not ready (<clauses>).".
- The run log gains one line when there is at least one such buy: a count, no symbol and no figure. In the public log a step is named by its first words, here "Before buying".

**What does not change.** No pick, size, limit, stop, target, status, chip, order of steps or decision word. A pick whose row carries no such note reads as in 1.16.1, cell for cell. The steps that already say "do not buy" (verify first, not funded, an invalid ticket) are unchanged: they need no second caution. With a check switched on, the plan holds the name itself and there is no note to show.

**No Apps Script change.** `31_Final_Decision_Column`, `28_Plan_Of_Record` and `27_Decision_Pages_v2` read the Do today cell as one text. The three tests the v2 pages run on it look for words the new sentences do not use ("no stop order is asked for"; "Verify ... before any change / acting / any new buy"; and "raise / place / verify" on a HOLD row only). The new suite pins those readers as they stand.

**`.github/workflows/ci.yml` 1.1.162.** Runs the new test file with the action plan's suites.

**`scripts/verify_deployment.py`.** Pin 1.16.1 -> 1.17.0.

**Version pins in seven existing test files** accept 1.17.0. No assertion about behaviour was changed in any existing test.

## Checks

- `tests/test_tap_v1170_plan_caution.py`: 24 functions, 74 cases. The reader on each of the plan's wordings (and a test that the wordings fed are the ones `scripts/daily_plan.py` writes, so a reworded note fails here); what is not a caution; the order of clauses; the buy step, the unverified-cut lead in front of it, the working-order and oversized-order steps; the steps and decisions that must not change; a full page run compared with the same run without the notes (same steps, order, symbols and sources; Decision, Qty, Limit and Stop equal; every other stock's row equal); the public form of the run log; the workbook readers; versions and the lane. Every symbol and figure is invented.
- The action plan's suites with it: 361 pass.
- 40 undo checks, each removing or reversing one part of the change: 40 fail a test.
- Whole suite: see the pull request.

## Read-back after the merge

The next Today Action Plan run after a plan day whose pick carries a wait note: the run log line `plan cautions (1.17.0): N open pick(s) carry a wait or not-ready note ...`, and on the page the buy step that opens "Before buying". On a day without a pick, or with a pick that carries no such note, the line is absent and the page is as before.

## Not in this change

Whether the commission check and the confirmation check should bind (`TFB_PLAN_COST`, `TFB_PLAN_CONFIRM`) is the owner's decision; both stay as he set them. A stop order attached to the buy cannot be prepared from here: the broker connector prepares market and limit instructions only.
