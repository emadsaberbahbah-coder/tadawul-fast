# TFB Commit Sheet — paper_book 1.3.1 [LOTS] (a lot sold before the book starts is not a name without prices)

Date: 2026-12-03 (Thursday) · Lane: research page only (Paper_Book) · A page note and the list of names read · No arm's result changes

## Why
The first run of 1.3.0 on main (3 Dec, dispatched for the owner's simulation) printed `1 of 35 name(s) without bars`, and the page carried the note "1 name(s) have no price bars: their orders read 'no price bar'".

No order was without a bar. The archive, read the same hour: all 23 ordered names (the plan's picks, the upside-arm labels, the rebound lists) have 47 bars since 26 Sep.

The cause is in 1.3.0. It moved the start of the price read from 10 to 45 days before the first plan, so arm J's first positions have their 21 closes. The same date also chose which lots of the cost-basis ledger to read prices for. Lots sold weeks before the book starts were therefore asked for (35 names against 31 the night before), and one of them has no bars in the archive. No arm reads such a lot: C holds the lots of the start day. So no result changed, and the note was wrong.

## What
**`scripts/paper_book.py` 1.3.1.**

- The lots whose prices are read are again those not sold by 10 days before the first plan (`LOTS_DAYS`), as before 1.3.0. The bars are still read from 45 days before it (`HISTORY_DAYS`).
- The note says what it counts: "N name(s) of an order or a holding have no price bars: an order of one reads 'no price bar'".

`scripts/verify_deployment.py` pins 1.3.1.

## Evidence
- `tests/test_paper_book.py`: 43 cases (1 new, P13). A lot sold inside the bars' window and before the lots' is not asked for and not counted; one sold inside the lots' window is, as before 1.3.0; the window's edge is pinned on both sides; the arms' rows on the page are the same with and without the sold lot.
- Hand mutants: 12 of 12 killed, the first being 1.3.0's own line.
- The version on main before 1.3.0 and this one on 600 random books: arms A to F identical (38,640 order results).
- Paper book, rebound watch, manifest-pin, workflow and CI harnesses on Python 3.11: 86 passed, 1 skipped. `ruff --select E9,F63,F7,F82`: clean.

## Not covered
- The lot without bars is still without bars in the archive. It was sold before the book started and no page needs it.

## Rollback
`git revert`: the note of 1.3.0 returns; no arm changes either way.
