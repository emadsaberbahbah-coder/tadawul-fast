# Commit Sheet — exit_plan 1.13.0 [STOP-CHECK]: one word says whether the broker's stop matches the stop of record (8 Dec 2026)

## Why

Outside review round 2 (uploaded by the owner on 8 Dec 2026, 15:20 Riyadh), findings CG-46 and CG-47, built
under the owner's standing instruction to go ahead with the recommended step.

A holding can carry four levels that mean four different things:

| Level | What it is | Who acts on it |
|---|---|---|
| Stop of record | this page's rule | the page, on a close |
| State rule's floor | a reading: above it a first stop is not sold while the US market is in a shock and still falling | nobody — it is not an order |
| Stop order working at the broker | an order | the broker, during the session |
| Fill | a fact | — |

Before this release the Exit Plan showed the stop of record and the broker stop as two numbers and left the
comparison to the reader. Three things could be misread:

- **A floor read as an order.** On a paused row the page named the floor, and a stop working above it at the
  broker would still sell during the session.
- **An old price read as a working order.** The "Broker stop" cell showed a price whether it came from the
  hourly capture or from a tab last written weeks ago.
- **A price with no share count.** A stop on part of the shares looked the same as a stop on all of them.

The Today Action Plan already turns most of this into steps (no stop, part of the shares, a stop below the
plan's). The Exit Plan is the page the levels come from, and it said none of it in one place.

## What changes

`TFB_EXIT_STOP_CHECK`: `on` in the workflow, `off` as the code's default (the 1.12.0 page, value for value).

With `on`, HOLDINGS gains a last column, **Stop check**. Each row that has a stop gets one word:

| Word | Meaning |
|---|---|
| ALIGNED | stop orders at IBKR cover every share, each within 1 % of the stop of record |
| BROKER TIGHTER | every share covered; the highest working stop is more than 1 % above the stop of record: the broker sells first |
| BROKER LOOSER | every share covered; the lowest working stop is more than 1 % under it: between the two only the page's close rule sells |
| CONFLICT | the row reads HOLD under the state rule and a sell stop works at IBKR above the rule's floor: the broker would sell where the page would not |
| PART COVERED | stop orders cover fewer shares than IBKR holds |
| OVER COVERED | stop orders cover more shares than IBKR holds — after a part sale, or with no shares left and no closing record of today; the extra could open a short |
| PRICE NOT READ | a stop works on every share and one price could not be read |
| NO STOP | IBKR holds the shares and no sell stop works on them |
| BY DECISION | the holding is under a cash offer whose sale is the owner's own: no stop is asked for |
| SHARES DIFFER | the stop matches, and IBKR's share count is not the page's |
| SOLD AT BROKER | IBKR shows the position closed today: the sale is a fact, whatever the row's action reads |
| NOT AT IBKR | a usable capture holds none of it and shows no stop on it (a share kept at another broker is not read here) |
| NOT KNOWN | no usable capture: nothing is confirmed |

How the word is reached:

- **Evidence:** the hourly IBKR capture only — the orders as IBKR returned them, with the shares each stop covers.
  It is the same capture, under the same age limit (`TFB_EXIT_IBKR_MAX_AGE_H`, 30 h), that already gives the page
  its broker stops.
- **Order of the checks:** a closed or absent position first; then the cash-offer decision; then the cover (none,
  part, too much, a price not read); then the state rule's hold; then the price.
- **The share count is IBKR's.** The cover is judged on what IBKR holds. When the page lists another count, every
  sentence says both.
- **Tolerance:** `TFB_EXIT_STOP_CHECK_TOL_PCT` (1). The Today Action Plan uses the same number
  (`TFB_TAP_STOP_TOL_PCT`), so the two pages call the same stop the same.
- **Without a usable capture** the word is NOT KNOWN. A price from the workbook's older broker tab still shows in
  "Broker stop", and the sentence names it "a record and not a reading of today". A fill record is not evidence
  of a working order, and the rule has no input for one.

Where it shows:

- **The row's Why:** every word but ALIGNED adds one sentence, "stop check <WORD>: …", with the levels, the shares
  and the capture's time. It replaces the older note "broker stop x is under the plan's y", which stays on an
  ALIGNED row.
- **The summary line:** the count of each word.
- **The rule line:** one sentence on the column, ending "A state-rule floor is a reading of this page, never an
  order."
- **The `_Exit_Plan` ledger:** a new last column, "Stop Check", holds each booked lot's word of the day, so the
  days a holding stood without a matching stop can be counted. A ledger of 20 columns is read as before.
- **The run log:** the counts only — no symbol, no price, no share count.

An example with invented figures. The stop of record is 92.00, the market is in a shock and still falling, the
last close is 91.50 and the state rule holds the row down to a close of 85.00. A stop works at IBKR at 88.00 on
all 10 shares:

> stop check CONFLICT: this page holds it under the state rule down to a close of 85.00 - a reading of this page,
> not an order - while at IBKR a stop at 88.00 on 10 share(s): the broker sells there, during the session, where
> this page would not; the stop of record is 92.00 (capture of 2026-11-11 06:30 Riyadh)

The word does not say which of the two should give way. That is the owner's decision.

## What does not change

- No stop of record, target, action, broker floor or state-rule reading. The word reads what the row already
  carries.
- The page's other fifteen columns, the e-mail's table and every reader of HOLDINGS: the risk watch reads the
  first 16 columns, the Today Action Plan reads `A1:P80`, and both find columns by name.
- With the rule off the page is the 1.12.0 page. Its 17th column is written blank, so switching the rule off
  clears the words.
- Nothing here places, changes or cancels an order.

## The review's five cases

| Case | Required | Here |
|---|---|---|
| T1 the page holds, a stop works at another level | a conflict, both levels shown | BROKER LOOSER or BROKER TIGHTER with both levels; CONFLICT when the hold is the state rule's (tests C2, C6) |
| T2 a part fill | the remaining position and the order's shares reconciled | the cover is judged on IBKR's count: SHARES DIFFER, PART COVERED or OVER COVERED, each with both counts (C3) |
| T3 the broker's stop fills while the page holds | the fill is the fact | SOLD AT BROKER, whatever the row reads; a stop left on it is named (C4) |
| T4 the capture is old or cannot be used | not certified | NOT KNOWN (C5) |
| T5 an older record against a newer capture | the capture decides; the record is kept | the capture gives the word and the broker stop; the tab is read and never written (C9b) |

CG-47 ("a fill record cannot show that protection is still working"): C5 shows that a capture's fills, or any
other key, change no word.

## Tests

- `tests/test_exit_plan_v1130_stop_check.py` (new, 14 tests, in the lean CI lane after `test_exit_plan_v1120_state`):
  - C1: the mode and the knobs; off is the 1.12.0 page.
  - C2: ALIGNED inside the tolerance, at both edges; BROKER TIGHTER and BROKER LOOSER with their sentences.
  - C3: NO STOP, PART COVERED, OVER COVERED, PRICE NOT READ, SHARES DIFFER; the two counts in every sentence.
  - C4: SOLD AT BROKER on a paused row; a stop left on a closed position; NOT AT IBKR.
  - C5: NOT KNOWN for no capture, an unreadable one, an unusable one and an old one; the older tab's price named.
  - C6: CONFLICT above the floor, BROKER LOOSER at it; the cover comes first; the rule itself sets the floor.
  - C7: BY DECISION under a cash offer.
  - C8: a row with no stop has no word; a class share under both spellings; an order with no shares left.
  - C9, C9b, C9c: whole runs — the column, the sentences, the counts, the ledger, the public log; an older tab
    against a newer capture; the state rule's hold with a stop above its floor.
  - C10: a provisional lot has its word and its Why still opens with PROVISIONAL.
  - C11: no sentence carries a cue another page reads (the action plan's arrow and state-rule sentence, the risk
    watch's offer sentence).
  - C12: the workflow, the pins, the lean lane, this sheet.
- Mutation run: 24 changes to the rule (each boundary, each word's condition, the evidence's age and usability,
  the column, the ledger, the sentence, the symbol match, a stop with no shares under it), 24 failed the suite. Two survived the first run — an
  unusable capture that carries a time, and an order with no shares left — and each now has a case.
- Older suites: five version pins widened to 1.13.0; three ledger-shape checks now expect 21 columns.

## Review

Codex P2 on #1220: with no shares at IBKR, no closing record of today and a sell stop still working, the word read
NOT AT IBKR and its sentence placed the stop at another broker. The capture names a position closed today only when
it carries a profit or loss for the day, so a sale at the entry price leaves no record. Such a stop now reads OVER
COVERED, with its shares and the warning that it could open a short. NOT AT IBKR is kept for a share with no
position and no stop in the capture. Test C4 holds both.

## After the merge

The next Exit Plan run on main logs one line, "stop check (1.13.0, on): …", with the counts. The page shows the
column. No Variable has to be set: the workflow's default is `on`.

## Limits

- The word is as old as the capture. A stop changed at the broker since reads the old way until the next capture
  (hourly in the US session).
- An order type the capture does not read as a stop (a trailing stop, for one) is not counted as cover.
- A holding at another broker is NOT AT IBKR every day. That is what is known about it.
- The ledger keeps one word a day for each booked lot. An event history of the broker's orders is not built.

## Rollback

Repository Variable `TFB_EXIT_STOP_CHECK=off`. That gives the 1.12.0 page and a blank "Stop Check" in the ledger.
