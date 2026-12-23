# decision_receipt 1.0.0 and plan_publication 1.0.0 - the day's decision, written once before the US open

- **Why:** O1 (config/operating_registry_v1.json) judges the system from 4 Jan 2027 on what was decided before each session. Every run of the action plan is archived; nothing says which one was the day's decision, on which settings and which code.
- **Plan:** `daily_plan` 1.37.0 writes, last, one private record of each publication (`_Plan_Publication`): the cut with its settings, code, render and quote times, made once a day, and the digest of the day's rows as the workbook gives them back. A verified page without a name leaves an empty cut. `TFB_PLAN_PUBLICATION`: on in the workflow, off in the code.
- **Receipt:** `today_action_plan` 1.20.0 leaves its run, that record and the broker's capture on the runner; a last step of its workflow (1.15.0) builds one receipt a session: each source by itself, every name of the cut with the ledger's row word for word, the recommendation apart from its status now, the holdings with what is touched and what remains, the broker compared both ways, the evidence with its ages and digests.
- **Statuses:** OPEN = BUY; WAIT = conditional, no order; EXECUTED = no new purchase; INVALIDATED = NO BUY; anything else, or a ticket that is not whole, makes the day technical.
- **One decision:** body, seal and proof, each appended and read back. Only a seal that the store's clock saw inside the four hours before the open counts. A job name that is running is waited for; two seals on two receipts are a conflict and no decision.
- **Class:** every receipt is a rehearsal, and says why, until the registry is frozen and its parents, the cut's settings and code, the quote times and the capture's digest are bound.
- **Switch:** repository Variable `TFB_RECEIPT_WRITE`, the owner's; off by default. Off: built and judged, nothing written.
- **Evidence:** the store's query was run on BigQuery on 23 Dec 2026 over a table given in line. **Unchanged:** every page, decision, size, order text and archive row.
- **Tests:** `tests/test_decision_receipt.py`, `tests/test_plan_publication.py`. **Rollback:** the two Variables, or git revert.

## After the review of 3809db5c (seven P1)

1. The cut keeps the original rows with their header and order. Only the four status columns may differ afterwards; a changed quantity, rank, order, row or header, and a day cut twice, are technical.
2. The main page's table must be whole at the cut: one title that counts its names, the header, that many names. A damaged table is technical; a whole table that counts none is an economic NO BUY.
3. The time of a reading is the end of the completed job, kept with the job's name in the proof; an end that is not known proves nothing. Body, seal and proof must agree in session, kind, receipt and whole digest, and come in that order.
4. The prices, times, events and cash of the sizing are kept from before the live prices. A price without a time or of a later time than the cut, a capture of a later time, an incomplete list of files and other settings than the registry's are faults. The registry must name every file of the decision and hold the settings.
5. A rehearsal is stored under kinds of its own and never takes the seal of a decision of record. A failed day under a frozen registry is a technical day of record. A missing broker capture stays UNKNOWN in the readiness and leaves the paper evidence valid.
6. Only a sale lowers what remains. Protection: a stop under the plan's level, on fewer or on more shares than are held is a BLOCK; one that cannot be read is UNKNOWN.
7. Every pick is judged as a ticket at the cut, whatever became of it.

New: a purchase that the plan withdraws before the open gets its own row and proof (`withdrawals_of()`); the decision stays as it was.

## After the review of 1df5c93c (nine P1)

1. A run that proves an earlier seal also writes the withdrawal it has in hand; a withdrawal written before its seal does not count.
2. The day's publication is one chain (`plan_publication.follow()`): the first cut is never replaced. Rows changed between two looks, a second cut or a torn record break the day for good.
3. Every change of a status is kept with its time, price and reason. A look first holds the ledger to the look before it, so a changed status is not vouched for.
4. The rows are compared as the workbook gives them, shares exactly; the decisions come from the verified rows alone.
5. Each input is held to the moment it was used: a price to the cut or to the end of the look, the render to the cut's day, the cash to its capture or its snapshot's day. A blank cell is no cash of zero; a real zero is evidence.
6. The registry holds the settings of each of the four producers. The exit plan and the rebound list leave their settings and code after each run (`--producer`), and each look of the plan its digests.
7. Each source has a day of its own: BUY, NO BUY, technical or OFF. A purchase of the rebound list on a day without a name on the main page is in the plan now (it was sized and then dropped); a missing page of the list is technical for the list alone.
8. The holdings are counted once a security; a sale never touches more than is held, and lots that disagree leave the quantity unknown.
9. A working purchase must be the plan's own shares inside its price zone. The capture needs a digest and a time within 30 hours before the run. Protection: `STOP_RAISE_PENDING`, `SHARES_WITHOUT_A_STOP`, `STOPS_ON_MORE_SHARES_THAN_HELD` are BLOCKs and stay visible beside something that could not be read.

Live effect of this change: the plan keeps a purchase of the rebound list on a day whose main page lists no name (paper, as every new purchase is). Nothing else of a page changes.

## After the review of def76202 (nine P1)

1. **Each source is sealed by itself** by the first receipt on which its own evidence was whole. The seal kinds are primary, rebound_list and technical. What fails or recovers in one source changes nothing of the other: its decision and its proven withdrawals stay. A withdrawal needs a later look of the same chain: the same cut, every look of the sealed record first, and INVALIDATED as the last word on that row after the sealed look. `decision_of()` puts the session together and names each source's receipt under "parts".
2. **One meaning of an empty cut.** Before the window opens (four hours before the US open) an empty cut is a look. The empty cut that stands when the window opens, or is made after it, is the NO BUY of each source that it was whole for (`no_buy`), whatever is cut later. A source it was not whole for may still decide.
3. The four status columns that the workbook gives back are compared with what the look wrote. A difference breaks the day.
4. Each change of a status carries the time its price was used. A price of a later time, or without a time, makes that source technical for the day; a later clean price does not repair it.
5. The cash is evidence whenever a name was sized on it, bought or turned away. A real zero stays valid.
6. A producer's record holds the digest of the page it left, and a run that leaves the page as it was leaves the record too. The cut keeps the rebound list's page digest and the record of its maker. The page, its time (before it was read, at most 120 hours for the list and 3 hours for the exit plan), every required file and the settings must be there. Under the frozen registry they must also be the registry's.
7. Lots are one position on the final decision page (today_action_plan 1.20.0) and the receipt takes the page's figure: shares are the sum over the lots of what each instruction touches.
8. Broker readiness: only an OPEN ticket authorizes a working purchase; sale limits are added up; a breach that can be read is a BLOCK beside an order that cannot.
9. The rebound page must state its count exactly once, zero included, with the places 1, 2, 3 and so on.

`test_upside_trial.py` now tests the order by what the trial sees, not by the text of the source.

**The purchase of the rebound list on a day without a name on the main page** (accepted by the reviewer; from this version on, nothing is applied backwards): the row is a PICK with rank 901 or more and the label SECOND SOURCE. Every reader of PICK rows sees it from then on: the arms of the paper book that follow the plan's picks, the evaluation of picks and the page. On such days those records had no row before. A comparison across the date of this release must split by the label.

## After the review of 7353ffd9 (eight P1)

1. The lookup of a producer's record at the cut stands by itself: a failure costs the rebound list its receipt and never its purchase.
2. An empty cut that stood in the window is kept whole (`earlier`: the cut, its last look, its looks). The receipt holds it to every rule that it has for a cut, source by source (`settled()`). Only a source for which it passed them all has decided NO BUY.
3. The cut keeps the price and its time of every candidate, taken or turned away (`considered`). A price of a later time, without a time or too old makes that source technical. A candidate without any price was not judged and is no fault.
4. A producer's record is written only when the run itself put the page there: `write_grid()` leaves what it wrote in a file on the runner, and the page is read back against it. A run without an update renews nothing. The exit plan's column Q is bound too.
5. A withdrawal needs the sealed record's transitions as a prefix, one unbroken line of that row and that name, and a last look before the open and not after the store's clock. The five minutes of tolerance do not cross the open. A receipt whose last look is later than the store's clock is not written.
6. Lots are reconciled as one security before any instruction is made (`join_lots()`, today_action_plan 1.20.0): one instruction, all the shares. Lots with different instructions stay apart and share the broker's figures by their size when the shares agree in all.
7. The decisions of the receipt authorize a purchase at the broker, not the ledger's rows. A purchase of a source with a technical day is UNKNOWN. Day orders of a session that has closed since the capture are to be verified.
8. A fault of the exit plan's evidence leaves the protection UNKNOWN; a BLOCK that can be seen stays. A missing Exit_Plan page is a fault of the holdings and of the protection, not of the purchase sources.

**Live effect:** the plan, the pages and the orders are as before, but for two lots of one name on the action page (they read as one position now). The producers' workflows leave a file on the runner; no page changes.

Accepted by the reviewer: 120 hours for the rebound list beside its four calendar days, 3 hours for the exit plan. For the reporting step (P2): the readiness on a session put together from two receipts is of the first one.

## After the review of 4e3a0559 (eight P1, three P2)

1. and 2. **Lots.** A security is one holding. Lots that do not ask for the same (another action, or another stop for shares that stay) make the whole position VERIFY, with what each lot asks for; no order is given for a part of it. This replaces the sharing of the broker's figures between lots. Before this version two lots always read VERIFY, so no order is weaker than today's.
3. The action page reads each record for the receipt by itself. One that cannot be read takes nothing from the others.
4. An empty cut decides only when it still was good evidence at the opening of the window (its last look at most three hours before). What it decided stays when a later look loses a page.
5. `order_fault()`: the looks, the changes and the use of each price follow each other to the second, and all of it lies before the open, the changes in between too.
6. The rebound list is bought from with the seats that the primary list left. When that list's evidence was not whole, the rebound list's day is technical, unless it had no name or the market did not ask for it.
7. The plan's own age limit of a price holds for every candidate, taken or turned away.
8. Shares that are known count against a limit whether their price was read or not.
9. (P2) A list that the market did not ask for is not judged by its prices. The day-order shares are in the broker's evidence. A withdrawal keeps the changes and the look that it rests on, and the digest of the record.

## After the review of da0d4ce1 (six P1)

1. and 2. The joining of lots (`join_lots()`, the points 6 and 1, 2 above) is withdrawn. The Exit Plan writes one row a security; today_action_plan 1.19.3, which this version stands on, reads every row of a security with more than one as VERIFY, on a fresh page and on an old one, and no owner's hold stands on such a row.
3. The shares of every confirmed stop count, its price read or not: more of them than are held is a BLOCK.
4. The record keeps an empty cut as its own look left it (`stood`). A later look that made no cut takes nothing from it and renews nothing; it says nothing of the lists itself. A cut before the window opens takes its place.
5. `order_fault()`: the cut lies inside the look that made it and before the prices of that look; each look's prices were used after the look before it; each change is on the prices of its look. The action plan's run began after the plan's last look and before the open, and nothing is later than the store's clock. The render of the main page is held to its second.
6. The record of the cut says of each table that it read which columns were missing, how many rows it had and whether a priced row had no symbol (`tables`: the two source pages, both calendars, the lots). One that was not whole makes the day technical. The main page's table is counted down to its next section, over blank rows, and needs every column that the plan reads.

Not done here (the reviewer: may follow): a price of a rebound name that no seat was left for still counts.

## After the review of 7de7f7c3 (six P1, one P2)

1. `record()` reads the store's clock first. When the plan's last look, the broker's capture, the action plan's run or the receipt itself is of a later time, nothing is written, on the sealing path and on the withdrawal path.
2. and 3. `table_state()` counts every row with something in a column that is read and no symbol, sees a column that stands twice in the page's own header, and a symbol with two rows that differ. The lots may hold a symbol on several rows. One symbol on both source pages is no conflict: the first page speaks for it, by the plan's rule.
4. The rebound list's table needs every column that the plan reads, once.
5. Every look leaves word of its own tables. The day rests on the look that cut it, on those that changed a status and on the last; one of them on a damaged table makes it technical.
6. The two columns of the withdrawal rule are fetched by daily_plan 1.36.1, a request of its own. The record holds the source pages, the calendars, the lots and the two lists to the columns that the readers take, and a test compares the two.
7. (P2) An empty cut counts only when its looks are the first looks of this day's record.

## After the review of d493f427 (three P1, two of three P2)

1. The record keeps the time of the row (`row_at`: the call and the high) beside the time of the price, for every candidate, at every look and with every change of a status. One of a later time than its use makes the cut, the look or the change invalid, and proves no withdrawal.
2. The plan reads the lots and both calendars to their last row (the ranges ended at 400 and 4,000). Tested with a worksheet that gives back only what a range asks for.
3. The day's own evidence begins with the look that made the cut which stands. An earlier empty cut is judged by itself (`settled()`).
4. (P2) The header of a table is the row that the plan's reader takes. A lot that is neither Active nor Inactive makes the table damaged.

Left for later: a ledger that holds only its header, on a day without a name.

## After the review of 3f265a87 (two P1)

1. `names_faults()` judges the prices, the calls and the highs by source: a later time on a name of one list says nothing of the other, at the cut and at the last look. A rebound list that the market did not ask for is not judged. A fault of the main list at the cut still makes the rebound list technical when it was bought from with the seats that were left. A pick that was withdrawn or bought at an earlier look is not judged again.
2. A withdrawal that rests on the call, the risk or the high needs the readable time of its row. One for a price at the stop, or for the fall since a report, does not.

## After the review of ca4998b9 (one P1)

The ticket and the rank of a pick are judged with the evidence of the cut (`names_faults()`), before the rule on the seats: when the main list's ticket was not whole and the rebound list was bought from, both are technical. A fault that came at a later look stays with its own source. Left for later: a structured cause of a withdrawal in place of its words.
