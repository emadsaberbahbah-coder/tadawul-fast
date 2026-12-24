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

## The commission screen and what the tariff leaves of the feasibility arm (ChatGPT's rulings of 23 and 24 December)

The ruling on the commissions: "The simulator already charges executions correctly; the feasibility screen needs correction: F1
tests the applicable single-sale and split-sale paths on the final quantity; realized simulated fees only when executed;
direct-stop risk calculations keep their actual two orders. No increase of risk to accommodate commissions." And on 24
December: "The previously reviewed paper implementation still calculated two fees in its feasibility screen. Correct that
calculation under the already agreed three-order convention ... F1's feasibility constraint belongs in three places before the
freeze: the commit sheet, O1's registered feasibility assumptions, an executable regression test in the paper portfolio, with
the reason visible in its results."

- **The screen** (`paper_portfolio.run`, with `round_trip_fees`): where a way has a commission ceiling, the final quantity is
  held to it on both paths that the exit plan can take - the sale in one order, and the sale in two (the first target sells
  half; the rest goes in an order of its own). Each order pays the tariff's minimum by itself, so a position of more than one
  share is tested with three charged orders; a single share leaves in one. The screen had counted two orders. What is charged
  on an execution does not change, and the planned loss at a direct stop keeps its two orders.
- **The word** (`paper_portfolio.TARIFF`): a ticket that the tariff does not let under the ceiling is turned away with "the
  commissions are too large for the ticket: infeasible under the tariff", or "... where its sale takes two orders: infeasible
  under the tariff". It is a row of the way's own stream, so the ledger carries it with its cause.
- **The constraint** (`paper_portfolio.feasibility`), at the paper book's default start (`TFB_PAPER_START_SAR` 80000 at 3.75)
  and the arm's registered lines:

  | | |
  |---|---|
  | The largest first ticket (7 % of the start) | USD 1,493.33 |
  | One order at the tariff's minimum, with the tax | USD 2.2885 |
  | One purchase and two minimum-fee sales | USD 6.8655 |
  | ... of the largest ticket | 45.97 bp |
  | The arm's ceiling | 35 bp |
  | The smallest ticket that passes with three charged orders | USD 1,961.58 (9.19 % of the start) |
  | The smallest ticket that passes with two | USD 1,307.72 (6.13 % of the start) |

  A first ticket of more than one share cannot pass the arm's own ceiling at this start. The arm says "infeasible under the
  tariff"; that is no evidence that its selection failed or that it succeeded, and it is read apart from both. No line is
  relaxed to admit a ticket. The tariff is to be validated order by order against the broker's statements; a correction of it
  is a dated amendment for the decisions after it.
- **Registered**: `config/operating_registry_v1.json`, `feasibility_arm.tariff_feasibility` (in ratios: the registry holds no
  amount), and the text of the funding check `cost`.
- **Tests**: `tests/test_paper_portfolio.py` - `test_p8_commissions_against_the_ticket_and_the_end_of_a_pilot` (13 shares pass
  with one sale and not with two; 19 do not pass and 20 do; a single share; two shares) and
  `test_p8_the_tariff_leaves_the_feasibility_arm_no_first_ticket_of_three_orders` (the figures above from the code, and the
  portfolio's own word on the largest ticket that the arm allows); `tests/test_operating_registry.py` holds the registered
  ratios to the code's figures; `tests/test_paper_ledger.py` - with a start of 20,000 the arm turns both names away with the
  word, with 40,000 it buys the first.
