# Commit sheet: one word for one working stop (today_action_plan 1.15.0, exit_plan 1.13.2, 9 Dec 2026)

Outside review of 9 Dec 2026: the Today Action Plan should show the Exit Plan's own stop-check word, not a note of its own. Built under the owner's standing instruction to go ahead with the recommended step. Merging is the owner's.

## What the live page showed

Checked on the live run of 9 Dec, 16:41 to 16:42 Riyadh, before any code was written.

- The Exit Plan's run log read: stop check on, every holding ALIGNED but one, which read BY DECISION.
- One of the ALIGNED holdings was held by the state rule. Its broker stop stood at the rule's floor, under the stop of record.
- The Today Action Plan, one minute later and on the same capture, gave that holding the step of a stop "below the plan". Its Note in section B is made from the same reading, so it said "broker stop below the plan".
- The Exit Plan's own Why for that row still carried the older note "broker stop x is under the plan's y", beside the word ALIGNED.

So one working order had two readings, and the second one was on both pages. The contradiction is real, not assumed.

## What changes

### today_action_plan 1.15.0

1. **The page reads the word.** It reads `Exit_Plan!A1:Q80` (was `A1:P80`). Column Q is the Exit Plan's "Stop check". A cell counts as a word only when it is capital letters and spaces, so a number or a formula error is never taken for one.
2. **Section B shows it.** The Note is the Exit Plan's word and what it means, for example "ALIGNED: stop in place" or "NO STOP: no stop at IBKR". On a holding the state rule holds, the words about the price name the floor: "ALIGNED: stop at the state rule's floor 85.00" (an invented level).
3. **One line under the tiles counts the words**, in the Exit Plan's order, with the time of the capture the Exit Plan judged them on. Example: "STOP CHECK - the Exit Plan's word per holding · IBKR capture of 2026-11-12 08:41 Riyadh: 2 aligned · 1 broker looser · 1 no stop". The line is in the alert style when a word asks for one (NO STOP, PART COVERED, OVER COVERED, CONFLICT). The run log carries the same line: counts only, no symbol and no price.
4. **One step no longer contradicts the word.** On a holding the state rule holds, the page asked to raise the broker stop to the stop of record. The Exit Plan sets the stop beside the floor there, and would call a stop at the stop of record a CONFLICT. Now:
   - ALIGNED: no raise is asked for.
   - CONFLICT (a stop already above the floor): no raise is asked for.
   - BROKER LOOSER (a stop under the floor): the step asks to raise it to the floor, and says why not to the stop of record.
   - An ALIGNED holding the rule does not hold is not asked to raise either.
   Every other step is the 1.14.1 step.
5. **The order text of Final_Decisions** for an ALIGNED held row reads "at the state rule's floor" in place of "below the plan's".
6. **One tone.** A holding under a cash offer whose sale is the owner's own reads "BY DECISION: cash offer, manual sale - no stop asked for" in the amber style. 1.14.1 said the same in other words and coloured the cell red, as a missing stop. The step for that holding is unchanged.

### When the word stands, and when the page keeps its own reading

A newer capture is never hidden behind an older word. The word stands only while the capture this page reads shows what the word was judged on.

| The Exit Plan's word | Stands when this page's capture shows |
|---|---|
| ALIGNED, BROKER TIGHTER, BROKER LOOSER, CONFLICT | a stop on every share, at the same lowest price as the Exit Plan's "Broker stop" cell |
| PART COVERED | a stop on part of the shares |
| PRICE NOT READ | a stop whose price is not read |
| NO STOP | no stop |
| OVER COVERED | a stop on every share, same price |
| BY DECISION | always: it is a decision, not a cover |
| NOT KNOWN | only when this page has no capture either |
| SOLD AT BROKER, NOT AT IBKR | only when this page's capture does not hold the shares |
| SHARES DIFFER | only when this page's capture also holds another count |
| a word this version does not know | always: it is shown as written |

When the word does not stand, the Note is the page's own, as before, and names the word the Exit Plan read: "no stop at IBKR (the Exit Plan's stop check read ALIGNED)". The line counts that holding apart: "1 read otherwise by this page's own capture (see the Note)".

A holding the page asks to verify, and one sold at the broker, keep the Note they had. The line still counts the Exit Plan's word for them unless the capture reads the holding otherwise. A page with no usable capture of its own says so at the end of the line, and still shows the Exit Plan's words with their capture time.

A column that is absent or empty leaves the page exactly as 1.14.1 wrote it: no line, the page's own Notes, the same steps.

### exit_plan 1.13.2

On an ALIGNED row the state rule holds, the Why now reads "broker stop x is at the state rule's floor f (the stop of record y is held)" in place of "broker stop x is under the plan's y". The rule line adds that a held row is set beside the floor. No word, level, action, column or knob changes. The Today Action Plan copies this Why into its step, so the step is fixed at the source.

## What does not change

- No decision. The decision is the Exit Plan's, as before.
- Nothing places, changes or cancels an order.
- No tile, no section C, no archive row kind.
- CONFLICT gets no step of its own. The Note and the line carry it, in the alert style. Whether it should ask for a step is a separate question for the owner.

## Switch and rollback

`TFB_TAP_STOP_WORD` = on (default) | off. Off is 1.14.1: columns A to P and the page's own Note. The workflow maps the repository variable and defaults to on, so no variable needs to be set. Rollback: the variable = off, or `git revert`.

## Tests

- `tests/test_tap_v1150_stop_word.py`: 38 tests, all with invented symbols, prices and share counts. It runs in the lean lane (ci.yml 1.1.153).
- `tests/test_exit_plan_v1130_stop_check.py`: new assertions for the 1.13.2 note (the floor note, the tolerance case, the rule off, the rule line).
- Version pins updated in the older Today Action Plan and Exit Plan test files and in `scripts/verify_deployment.py`.
- Local run of the Today Action Plan and Exit Plan suites: 340 passed.

### Mutation run

39 changes were made to the new code, one at a time. Each one failed at least one test.

| Area | Mutants | Killed |
|---|---|---|
| when the word stands (cover, price, NOT KNOWN, custody words) | 7 | 7 |
| the Note (the word read, the floor, no rule, verify first) | 5 | 5 |
| the steps (raise held back, floor step, both branches) | 7 | 7 |
| the line (order, alert, no capture, counts, style, on the page) | 7 | 7 |
| the order text of Final_Decisions | 1 | 1 |
| readers, range, switch, log, capture time, an unknown word | 9 | 9 |
| exit_plan 1.13.2 (note, levels, rule line) | 3 | 3 |

One mutant survived the first pass: a holding to verify stood on the word in its order text, and no test said it must not. An assertion now does. One pattern did not match its source line and was rewritten before it counted.

## For the owner

1. Merge the pull request.
2. Nothing else is needed. The next runs of the Exit Plan and the Today Action Plan show it: the line under the tiles, and the Notes of section B.
3. Read-back after the first run: the run log line "stop word (1.15.0, on): ..." should carry the same counts as the Exit Plan's "stop check" line of the same hour.
