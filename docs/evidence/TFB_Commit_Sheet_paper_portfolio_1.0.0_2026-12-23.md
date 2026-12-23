# paper_portfolio 1.0.0 - the executable paper portfolio of O1

- **Why:** O1 (sections O3 and O4) measures the system on a portfolio that executes on paper what was decided before each session. The paper book's arm A decides a session's cash with that session's later prices; it stays as it is for comparability.
- **Change:** a pure engine, no reading and no writing: the original rows of sealed decisions of record, reservations before the open, DAY limit fills (the low strictly under the limit), the buy day's stop, gaps, whole-share half sales, dividends and splits in cash, the volume cap, and after each close the live exit rule itself (`exit_plan.exit_levels`).
- **After the review of 7efd6f8d (seven P1):**
  1. lines of its own (places, a name, exposure, planned loss of one and in all, cash floor), reserved in the plan's order on what the last close knew, kept for the session;
  2. the first thing that cannot be told ends the simulation: its cash is never free for another purchase and no later performance is reported;
  3. a split counts only where the prices show it;
  4. exact decimal money;
  5. a bar on a verified day without trading is a contradiction and trades nothing; bars outside the sessions are left out; a price is asked for only where the session needs it, so a stop at the open does not wait for a missing low;
  6. each close is a row with the cash, the positions, their prices and the equity; after a change nothing is a plain addition;
  7. rehearsals only when asked for by name; a purchase withdrawn before the open is none, one withdrawn at or after it is a working order.
- **Evidence:** on 400 random histories one position equals `exit_replay.walk()`, the reviewed replay of the live rule, to 1e-9. Cutting the prices at any session leaves every earlier row the same.
- **Unchanged:** everything live. **Tests:** `tests/test_paper_portfolio.py`. **Rollback:** git revert.

## On the receipt of 23 December (each source sealed by itself)

- The orders and the names of a source are read when that source's own day is BUY or NO BUY, also on a day when the other one was technical. The prices of the sizing come from the receipt that was sealed for that source (`parts`).
- Each close also holds the overnight exposure (`overnight()`): the share invested, the largest position, the loss down to the working stops, and the loss if every position opened 5, 10 or 20 % lower. A position without a stop leaves the loss to the stops unknown. No rule reads it.
- The numbers of `LIMITS` are the reviewer's, for paper alone.
- A test runs the whole path: a receipt built with a failed list, its seal, the withdrawal of its purchase, the recovery of the list, and both sources in the ledger.

## After the review of c138a6f8 (the four on execution; the evidence and the ledger follow)

1. A stop that this session's open cancelled (a split, a special dividend) bars a new purchase of the same session; the close sets it again.
2. The portfolio's own lines are asked before the name's evidence: a full portfolio turns a name away and does not end the simulation for want of its prices.
3. A split that leaves no whole share is paid in cash and ends the position (`settled`); the row of every split says what was paid for a part of a share.
4. Prices with a slippage or a spread are exact decimals.
