# A calendar run that asked and published nothing is seen

**Date:** 24 Dec 2026. **Class:** a control due before the freeze (ChatGPT, review of 28a1adda: "a known failed publication must prevent fresh economic authorization"). It selects no name.

| Script | Version |
|---|---|
| `scripts/run_calendar_sync.py` | 1.3.7 |
| `scripts/plan_publication.py` | 1.1.2 |
| `scripts/daily_plan.py` | 1.40.1 `[FAILED-PUBLICATION]` |
| `scripts/decision_receipt.py` | 1.0.5 |

## The hole
A run that could not hold its record in one cell published nothing, as it should. It had just read a report of 12 November; the page that was left said 24 December, and the cut that followed bought on it. The same holds for every failure between the provider's answer and the record: a refused write, a tab that cannot be read, a run that is stopped.

## What happens now
1. **One name a run.** Before its first request a run that writes leaves its mark in the private tab `_Run_calendar_sync_begun`: the time, the run's id and a name of its own, new every time. If the mark cannot be written, nothing is asked and nothing is published.
2. **The record carries the same name.** It is written for every run that wrote its page, also when the page reads as before. A run that a newer one has overtaken writes none.
3. **The cut reads the mark beside the record.** When the two are not of one run, a run has read something that no page and no record holds. The calendar is then not shown to be the whole of what is known (`attempt_fault`, `harvest_fault`). The main list's day is technical, whatever its names say, and leaves no seat to the rebound list. A near report still blocks its name.
4. **Until the seal.** The receipt reads the calendar's page, its record and the mark once more when it is built, and again just before the first economic seal of the main list (`calendar_now`, `daily_plan.calendar_since`). A failed run, an answer that was no report, a nearer report or another dividend since the cut leave that list technical, or unsealed for the next run of the step. The cut is not changed. A decision that is sealed already follows the plan's withdrawals, as before.

## After the review of 0ee57970 (HOLD: 8 of the reviewer's 10 cases failed)
P1-1, what happens after the cut: point 4. P1-2, the seat that a stale block released: point 3. P1-3, times that do not say which run published: points 1 and 2. In place of the first version's rule "a mark later than the record".

## What leaves no mark
A dry run; a run with `TFB_PLAN_PUBLICATION` off; a run that stops before it asks (a decision page that is not whole). Those know nothing new, and the last whole page stands for its 36 hours.

## Cost
A run that fails after it asked makes the next day's main list technical unless a run is started again before the cut. The failed run is red in GitHub Actions, about 18 hours before the cut. A receipt that is built while a calendar run is at work (a few minutes from about 12:15 UTC) finds the main list technical; a technical seal does not bar the economic one of the next run of the step.
The first run after the merge gives the mark and the record their names. Until it has published, the main list's day is technical.

## Tests
`tests/test_calendar_attempts.py`: 58 cases, with three runs on one workbook (published, refused, published) and what a run says between the cut, the last look and the seal. `tests/test_attempt_review_0ee57970.py`: the reviewer's 10, byte for byte. 26 deliberate faults, all caught.

## Rollback
Revert the commit. The tab may stay; nothing else reads it.
