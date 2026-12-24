# A calendar run that asked and published nothing is seen

**Date:** 24 Dec 2026. **Class:** a control due before the freeze (ChatGPT, review of 28a1adda: "a known failed publication must prevent fresh economic authorization"). It selects no name.

| Script | Version |
|---|---|
| `scripts/run_calendar_sync.py` | 1.3.7 |
| `scripts/plan_publication.py` | 1.1.2 |
| `scripts/daily_plan.py` | 1.40.1 `[FAILED-PUBLICATION]` |

## The hole
A run that could not hold its record in one cell published nothing, as it should. It had just read a report of 12 November; the page that was left said 24 December, and the cut that followed bought on it. The same holds for every failure between the provider's answer and the record: a refused write, a tab that cannot be read, a run that is stopped.

## What happens now
1. Before its first request a run that writes leaves its mark in the private tab `_Run_calendar_sync_begun`: the time and the run's id. If the mark cannot be written, nothing is asked and nothing is published.
2. After the publication the run's own record is written, as before. It is the later of the two.
3. The cut reads the mark beside the record. A mark later than the record means that a run read something that no page and no record holds. The calendar is then not shown to be the whole of what is known (`harvest_fault`), and the day of a list that needed it is technical until a run has published.
4. The cut keeps the mark with the record, so the receipt measures it again.

## What leaves no mark
A dry run; a run with `TFB_PLAN_PUBLICATION` off; a run that stops before it asks (a decision page that is not whole). Those know nothing new, and the last whole page stands for its 36 hours.

## Cost
A run that fails after it asked makes the next day's main list technical unless a run is started again before the cut. The failed run is red in GitHub Actions, about 18 hours before the cut.

## Tests
`tests/test_calendar_attempts.py`: 27 cases, with three runs on one workbook (published, refused, published). 11 deliberate faults, all caught.

## Rollback
Revert the commit. The tab may stay; nothing else reads it.
