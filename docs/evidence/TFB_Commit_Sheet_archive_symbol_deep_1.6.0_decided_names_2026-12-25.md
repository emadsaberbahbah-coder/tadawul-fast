# Commit sheet: archive_symbol_deep 1.6.0 - bars for every name of a sealed decision (25 Dec 2026)

**What was wrong.** From 4 January the paper ledger (#1363) follows every name of a sealed decision on the daily bars of `symbol_bars_daily`: its fill, its stop, its sale and its return up to 365 sessions later. No set of the nightly bars job promises those names. The daily plan may take any of the first five names of the rebound list; the job took arm E's first three. On the 19 lists from 30 November to 24 December, 14 of the 31 names that stood at the fourth or the fifth place have no bars today. The main list has the hole too: 4 of its names have no bars, on 4 of the 6 sessions from 17 to 24 December. Had the plan bought one of them, that purchase could not have been told, and with it neither the worth of that paper portfolio nor the size of its later purchases.

**How it was found.** By running the ledger, with its writing off, on the real sealed rows of 23 and 24 December and then asking the store which names have prices; and by replaying the sessions of 17 to 24 December with the scripts of the stack on the archived pages and prices of those days, where 6 names were "not measurable: no prices for the name".

**What changes.** One more reason in the set query, `decided`: every name of both lists of a sealed receipt (`decision_receipts`, the row `body`) of the last 560 days, taken or not, the most recent first, at most 300. 365 sessions are some 530 calendar days. The names enter the deep set only (bars, no provider call that is counted), before arm E's names, the ROI ranks and the leaders, so a full deep set gives those up first. The run says one count and warns if a name is not in the set; the log names nobody.

**Order of the day.** The receipt is sealed before the open of day D. The bars job runs about 06:20 UTC of D+1 and loads the whole history of the name. The ledger runs at 09:41 UTC of D+1. If the bars come later, the ledger tells the name again as a revision, as it does today.

**What does not change.** Without the table, or when its check fails, the query and every log line are those of 1.5.3, word for word. No decision, score, page, setting, analyst load or news load is touched. No new repository Variable.

**Tests.** `tests/test_archive_symbol_deep.py` D15: the query for all sixteen combinations of the other switches with and without the receipts; both lists of `decision_receipt.SOURCES`; the time that 365 sessions take; the order and the caps; a whole run with the table, without it and with a failing check; no name in the log. Eight faults were put in one at a time and each was caught. The query ran on the live store: 20 names from the two receipts that are there.

**Rollback.** Revert the commit.
