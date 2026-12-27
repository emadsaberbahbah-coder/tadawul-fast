# Commit sheet: decision_receipt 1.0.6, who granted a decision, and on what (27 December 2026)

## Why
The freeze of the operating registry has to show that the designated rehearsal was decided by the code and the settings that are frozen. ChatGPT's review of the freeze tool (d3cfbc1d) found two facts that no row of the store holds:

- P1-1. A receipt holds the calendar as it was read when the receipt was built. The step reads it again before the main list's seal and before its proof, and a proof may complete the seal of an earlier run. A calendar run with other settings between those readings, or another run's own evidence, left no trace.
- P1-2. A list can be settled by an earlier empty cut. Which one did depends on the class of the run and on the rights that the session before had proved, and the receipt did not say which it was.

The ruling: "Make the evidence of the actual authorization durable and bound to that authorization", and "preserve the controlling cut per source as part of the receipt's proved evidence". This is the producer's half, on main by itself, so that the receipts of 28 December carry it. The freeze tool reads it in #1366.

## What changes
`scripts/decision_receipt.py` 1.0.5 -> 1.0.6.

- The body of a proof, until now the time and the job of the reading that it is of, has a third entry, `by`: `receipt_id` and `sha256` of the receipt of the run that writes the proof, and `calendar`, for each reading of the calendar that this run made up to then, in their order, the SHA-256 of the settings and the files of the calendar's run (`made_by()`; empty when a reading names none). An ordinary run has three, all the same, and its receipt is the one it proves.
- Each list of a receipt has `settled_by`: when the earlier cut was made that settled it, as `settled()` found it in that run, or null.

**A limitation.** A run that completes an earlier run's seal does not store its own receipt, so the receipt that its proof names under `by` is not in the store. What the store shows is that it is another one than the receipt that is proved, by id and digest. That is enough for the one reader of the entry: the freeze refuses such a rehearsal. No further receipt is written for it (the reviewer's ruling on 305e98de).

## What does not change
Nothing is judged by either: which list is sealed, proved or withdrawn, when, under which job names, and what a reader takes for the decision are as in 1.0.5. A proof of before has no `by` and counts as it did. The number and the moments of the calendar's readings are the same. No switch and no table is new.

## Tests
`tests/test_receipt_authorization.py`: 17 cases on the step's own workbook and store. An ordinary run; a calendar that was made otherwise at the first, second or third reading, which shows at its place; a run that completes another's seal; the same rows with any note, or none, are the same decision; the digest is of the settings and the files alone; the cut that settled a list. 10 deliberate faults, all caught. The suites of the receipt, the calendar, the plan and its record: 7,524 passed, 1 skipped.

## Rollback
Revert the commit. The rows that were written keep the entry; no reader but the freeze tool asks for it, and without it the freeze refuses the rehearsal.
