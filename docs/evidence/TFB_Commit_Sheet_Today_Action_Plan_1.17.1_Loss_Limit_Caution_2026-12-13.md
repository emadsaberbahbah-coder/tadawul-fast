# Commit sheet - today_action_plan 1.17.1 [PLAN-CAUTION]

13 December 2026. The loss limit's note is a caution too.

## What was wrong

Since 1.17.0 the line that gives a buy opens with what the Daily Plan's checks under test say against it. The first
pick to carry cautions on the live page showed four of its five. The plan's loss limit under test writes

    [observe] loss limit: the account is down ... - no new buy until it is back inside the limit - would hold

It ends "would hold". 1.17.0 read the notes that end "would wait" and the readiness line, and passed this one by:
the buy line said nothing of the one check that would hold every new buy. The whole note stayed in the reason cell.

## What changes

`plan_cautions()` reads a note that ends " - would hold" as a caution: the loss limit in a few words with its own
figures (the date its record was read to and the rule's own sentence stay in the reason cell), any other check in
the plan's words. The buy stays listed, the checks still do not bind, and a pick without such a note reads as
1.17.0. Decision, quantity, limit and stop of every stock are unchanged.

## Checks

| Check | Result |
|---|---|
| `tests/test_tap_v1171_loss_limit_caution.py` | 26 cases pass |
| The action plan's suites | pass |
| Undo checks | 11 of 11 changes undone one at a time are caught by a test |
| The live row of 13 December, read with the new function | five clauses, the loss limit first, in the plan's order |

## Read-back after the merge

The next Today Action Plan built on a plan whose open pick carries the loss limit's note names it in the buy step,
before the other notes when the plan wrote it first.

## Rollback

Revert the commit; no setting is involved and no data is changed.
