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
