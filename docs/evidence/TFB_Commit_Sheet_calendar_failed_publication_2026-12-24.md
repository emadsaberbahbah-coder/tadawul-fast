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
3. **The cut reads the page, the record and the mark, and the three have to be of one run** (`one_run_fault`). When they are not, or one of them is not there, a run may have read something that no page and no record holds. The main list's day is technical, whatever its names say, and leaves no seat to the rebound list. A near report still blocks its name.
4. **Until the proof of the seal.** The receipt reads the calendar's page, the dividend tab, the run's record and the mark once more when it is built, and again just before the main list gets its first economic authority: before its seal, and before the proof of a seal that an earlier run left (`calendar_now`, `daily_plan.calendar_since`, `since_faults`). Both readings ask the same: a failed run, an answer that was no report, a nearer report, another dividend, a dividend tab that does not agree with the record, and under a frozen registry other settings or code. Any of them leaves that list technical, or unsealed for the next run of the step. The cut is not changed.
5. **A seal without its proof authorizes nothing.** It is proved by a run whose own receipt speaks for that list, and by no other.
6. **After the proof only the plan's withdrawals count, and the calendar takes none of them away** (`faults(stops=True)`, `withdrawn_since`). A price that has crossed its stop needs the record of the plan and whole price tables, nothing of what had allowed the purchase. Any other change of the plan needs the plan's own evidence whole.

## After the review of 0ee57970 (HOLD: 8 of the reviewer's 10 cases failed)
P1-1, what happens after the cut: point 4. P1-2, the seat that a stale block released: point 3. P1-3, times that do not say which run published: points 1 and 2. In place of the first version's rule "a mark later than the record".

## After the review of b30e26fd (HOLD: 12 of the reviewer's 24 cases failed)
P1-1, an interrupted seal that was proved after adverse evidence: points 4 and 5. P1-2, a calendar failure that suppressed a stop's withdrawal: point 6. P1-3, the last look that asked less than the first: point 4. P1-4, a seat given out beside a missing mark or another run's page: point 3.

## What leaves no mark
A dry run; a run with `TFB_PLAN_PUBLICATION` off; a run that stops before it asks (a decision page that is not whole). Those know nothing new, and the last whole page stands for its 36 hours.

## Cost
A run that fails after it asked makes the next day's main list technical unless a run is started again before the cut. The failed run is red in GitHub Actions, about 18 hours before the cut. A receipt that is built while a calendar run is at work (a few minutes from about 12:15 UTC) finds the main list technical; a technical seal does not bar the economic one of the next run of the step.
The first run after the merge gives the mark and the record their names. Until it has published, the main list's day is technical.

## Tests
`tests/test_calendar_attempts.py`: 79 cases, with three runs on one workbook (published, refused, published) and what a run says between the cut, the last look, the seal and its proof. `tests/test_attempt_review_0ee57970.py` and `tests/test_attempt_review_b30e26fd.py`: the reviewer's 10 and 24, byte for byte. 50 deliberate faults, all caught.

## Rollback
Revert the commit. The tab may stay; nothing else reads it.
