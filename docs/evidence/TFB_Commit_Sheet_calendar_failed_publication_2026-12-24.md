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
4. **Until the proof of the seal.** The receipt reads the calendar's page, the dividend tab, the run's record and the mark once more when it is built, and twice more before the main list gets its first economic authority: before its seal, and, after the seal was read back, before its first proof, whoever wrote the seal (`calendar_now`, `daily_plan.calendar_since`, `since_faults`). Every reading asks the same: a failed run, an answer that was no report, a nearer report, another dividend, a dividend tab that does not agree with the record, and under a frozen registry other settings or code. Any of them leaves that list technical, or unsealed for the next run of the step. The cut is not changed.
5. **A seal without its proof authorizes nothing.** It is proved by a run whose own receipt speaks for that list and stands by the same picks, each to be bought or waiting as it was, on the same tickets (`as_before`), from the same record of the plan's day or one that goes on from it (`goes_on`), and by no other. Until then the list has no decision of its own (a technical day): a pick that waits or was withdrawn since gets no first authority through the older seal, not even for the moment between its proof and the withdrawal's own.
6. **After the proof only the plan's withdrawals count, and the calendar takes none of them away** (`faults(stops=True)`, `withdrawn_since`). A price that has crossed its stop needs the record of the plan and whole tables of prices, nothing of what had allowed the purchase, and no other table. The price, its time and the ticket's stop say that it has (`daily_plan.stop_crossed`, the plan's own rule), at the row's last change or at the plan's last look; the words of the status are for a reader. Any other change of the plan needs the plan's own evidence whole.

## After the review of 0ee57970 (HOLD: 8 of the reviewer's 10 cases failed)
P1-1, what happens after the cut: point 4. P1-2, the seat that a stale block released: point 3. P1-3, times that do not say which run published: points 1 and 2. In place of the first version's rule "a mark later than the record".

## After the review of b30e26fd (HOLD: 12 of the reviewer's 24 cases failed)
P1-1, an interrupted seal that was proved after adverse evidence: points 4 and 5. P1-2, a calendar failure that suppressed a stop's withdrawal: point 6. P1-3, the last look that asked less than the first: point 4. P1-4, a seat given out beside a missing mark or another run's page: point 3.

## After the review of eaf15b1a (HOLD: 8 of the reviewer's 19 cases failed)
P1-1, a calendar run that began between the seal and its proof: point 4. P1-2, an older seal that was proved for a pick that waits or was withdrawn: point 5. P1-3, a crossed stop behind an earlier reason: point 6; a pick that a report had turned away first and whose price crosses its stop at a later look is withdrawn too. P1-4, a tab's row under another spelling of the pick: the lookup is by security (`plan_publication.security_key`), as in the cut.

## After the review of ef43203f (HOLD: 12 of the reviewer's 17 cases failed)
P1-1, a seal that landed while a second run was at work and was taken for that run's own: every economic seal is held to the run that would prove it, immediately before the proof. P1-2, a proof that named a reading which had not held the seal or its body: what is proved is what the last reading holds, whole. P1-3, a crossing between two looks that no receipt saw, or whose withdrawal was cut off: the plan's record keeps the first look on whole prices that shows a pick at or under its stop (`crossings`), and a withdrawal that was written is proved by any later run, whatever the price does since. P1-4, a call without a time, or of a later one, that kept the ticket out of the receipt and with it the crossing: a withdrawal on a stop needs the plan's record, whole and in order, of the very cut, and a price, its time and the tables of its own look. A pick beside it without a verdict, damaged prices at another look and a last look of hours ago keep it back no longer either; each still keeps the list from authorizing anything.

## After the review of 3b824b62 (HOLD: 4 of the reviewer's 10 cases failed)
P1-1, a pending seal that was proved from another history of the plan's day. What proves a seal is its whole body, with the plan's record in it, and `as_before` compared only the picks and their tickets. So a tab that had been put back to an earlier look, and was looked at again, proved a seal that rested on a look which no record holds any more. The run's own record has to go on from the seal's now. Nothing that a look has written down is ever taken back (`plan_publication.follow`), so the looks, the changes of a status, the crossed stops and the empty cuts of the seal's record are the first ones of the run's, in every letter, and the cut is the same; or the seal's cut was empty and the run's record keeps it among those that were cut again. Without a look more the two records are the same, whole. A withdrawal asks for its own line of looks as before and is not touched. What it costs: a day whose record was changed by hand between a seal and its proof has no decision of that list.

P1-2, a stop that a money column of the lots had stopped. A look whose table of the lots lacked nothing but the realized gain showed the price at 40 under a stop of 46, the plan said INVALIDATED, and the purchase stood: the receipt took every damaged table but the calendar's two for a damaged price. Whether a price crossed a stop now rests on the two tables that hold prices, the ticket and the times (`plan_publication.price_tables_fault`). One thing of the lots does come before a stop: that the pick was bought. A look whose lots name the pick and cannot say whether it was bought (its status, its day or its symbol cannot be read) takes nothing back and says so in the record (`unsaid`, `daily_plan.unsaid_lots`); the next look that can read them decides. A price table that is damaged shows no crossing, as before.

## After the review of 27a64105 (HOLD: 12 of the reviewer's 21 cases failed)
P1-1, an Active lot whose day of purchase cannot be read. The plan took it for a lot of 1970, so the pick was "not bought": it was authorized at the first look, and withdrawn at a later one when its price was under the stop. P1-2, an ambiguous table that made a purchase. Of two columns of one name the first was believed, the row read EXECUTED, and that word is final: the clean look after it, without any lot of the pick, could no longer withdraw it. The other order of the same columns gave the other end.

**One answer for both: a look that cannot tell whether a pick was bought gives that pick no verdict.** `daily_plan.unsaid_lots` is asked before anything is said to be bought. The row reads CHECK, with the words "the portfolio ledger names it and does not say whether it was bought". CHECK is the plan's own word for a look that can neither open nor invalidate, and no end: the page offers no purchase, the receipt authorizes none, nothing is withdrawn, and the next look that can tell gives EXECUTED, INVALIDATED or OPEN on its own evidence.
- A lot cannot tell when its status is none, or when it is Active and its day is blank, no date, or still to come. A lot that does say that the name was bought today decides for its name, whatever stands beside it. A table cannot tell when one of the three columns that say it (Symbol, Status, Buy Date) is missing or stands there twice; it then speaks for every pick that it names.
- Rows that read EXECUTED or INVALIDATED keep their word, and `TFB_PLAN_FILL_WINS` works as before - on a lot that can be read.
- The receipt withdraws nothing of a name while the plan's last look cannot tell, not on an earlier look either: a crossing of noon is kept, and counts as soon as a look says that the pick was not bought.
- The lot of one pick keeps no other pick's withdrawal back. And a look that changed a row to CHECK for this reason alone is not one that the day's status rests on, so the next clean look can authorize although the first one's table was damaged. A CHECK for any other reason is held as before.
- The Filled note of an earlier day is written once, so it takes nothing from an ambiguous table either.

One expectation of the case before changed with it: a pick whose price was under its stop at the look that could not tell, and above it at the next one, reads OPEN now. It read INVALIDATED on the page while the store kept its purchase.

## After the review of 4c22b9b2 (HOLD: 12 of the reviewer's 22 cases failed; "I accept your choice of CHECK for ambiguous lots")
P1-1, a CHECK that decided nothing still damaged the next decision. The change to CHECK stood in the record with the price beside it. That price had not been read, and a stamp of a later time, or none, made the day technical for good: the next clean look authorized nothing, and a near report withdrew nothing. `verdicts()` is now the one list of the changes that rest on something, for the tables and for the price; the look that cannot tell is left out of both, for that pick alone. Every other change, the last look and a crossed stop are held as before.

P1-2, the day of a purchase was the first thing in the cell that looked like one: 2026-11-101 was the 10th, and "2026-11-09 or 2026-11-10" the 9th. `lot_date` takes one whole date, with or without a time of day, and nothing beside it. A date that is two days to two people (11/10/2026) is none. The note of an earlier day's purchase uses the same reading. The other dates of the workbook are read as before.

P1-3, a lot of QQA said nothing of the pick QQA.US. Whose a lot is, is now said by the shared identity (`plan_publication.security_key`); QQAB.US stays another security. Only the pick's own spelling can say that it was bought. Under another spelling, a lot that is held makes the look one that cannot tell, whatever its day is. The same hole stood at the cut, where a holding under another spelling was bought a second time: the name is "already held" there now, and the page says under which spelling. Not changed: the cool-down after a sale and the re-entry test read a closed lot by its letters, as they did.

## After the review of ecee1f95 (HOLD: 17 of the reviewer's 23 cases failed)
P1-1, a lot that a person typed as NG, PL, LINK, DJI or CC was no lot of NG.US: the shared normalizer reads these letters as a metal, a coin or an index, so the plan bought the share a second time, authorized it at a first look and took a standing purchase back. The shared identity now reads a ticker with nothing beside it as a share of the United States (`page_word`, in the request below this one), and the three readings of the lots use that identity. What says that it is something else (NG=F, COMM:NG, LINK-USD, ^DJI) or is listed elsewhere stays apart.

P1-2, two places for one security. QQA-B.US and QQA.B.US, each ranked, priced and on the calendar, were two picks and two proved purchases. A main page with two rows of one security is now no whole table (`repeated`): the main list's day is technical, the page says why, and the names are diagnostic rows. The calendar's run still asks for both names and publishes. A rebound list with two such rows is damaged in the same way, and the rebound list buys no security that the main list has under another spelling. The receipt holds this by itself, from the rows of the plan: a source that decides one security twice decides nothing, and where both lists buy one security neither does. One expectation of `tests/test_decision_receipt.py` changed with that ruling: its two lists bought the same name.

P1-3, the rest after a sale. A lot of QQA sold yesterday let QQA.US back at once. `lots_of` gives what the lots say of a security under any spelling: its holding, and the last sale inside the cool-down. The page names the spelling. The re-entry test, which only observes, still reads the letters; it needs the same identity before anybody enforces it.

## What leaves no mark
A dry run; a run with `TFB_PLAN_PUBLICATION` off; a run that stops before it asks (a decision page that is not whole). Those know nothing new, and the last whole page stands for its 36 hours.

## Cost
A run that fails after it asked makes the next day's main list technical unless a run is started again before the cut. The failed run is red in GitHub Actions, about 18 hours before the cut. A receipt that is built while a calendar run is at work (a few minutes from about 12:15 UTC) finds the main list technical; a technical seal does not bar the economic one of the next run of the step.
The first run after the merge gives the mark and the record their names. Until it has published, the main list's day is technical.

## Tests
`tests/test_calendar_attempts.py`: 740 cases, with three runs on one workbook (published, refused, published), what a run says between the cut, the last look, the seal and its proof, and 54 days at random (price, damaged prices, calendar run, receipts that are skipped, a store that fails at any write). `tests/test_attempt_review_0ee57970.py`, `_b30e26fd.py`, `_eaf15b1a.py`, `_ef43203f.py`, `_3b824b62.py`, `_27a64105.py`, `_4c22b9b2.py` and `_ecee1f95.py`: the reviewer's 10, 24, 19, 17, 10, 21, 22 and 23, byte for byte. 199 deliberate faults, all caught. In `tests/test_decision_receipt.py` six expectations changed with the ruling: an older seal without a proof is no longer proved by the run that withdraws its purchase, and a price at or under the stop withdraws whatever the call's time is.

## Rollback
Revert the commit. The tab may stay; nothing else reads it.
