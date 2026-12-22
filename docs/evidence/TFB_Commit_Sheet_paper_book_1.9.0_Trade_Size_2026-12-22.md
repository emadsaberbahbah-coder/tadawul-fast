# paper_book 1.9.0 [SIZE]: the plan's picks at 10 % of the arm each (22 Dec 2026)

## Why

Owner, 22 Dec 2026 02:16 Riyadh: fewer than ten holdings, so a trade of about a tenth of the account; the number of shares and their price must be considered; the test can be measured without real cash, as if the recommendations had been carried out.

The Daily Plan sizes a pick so that its stop loses 1 % of the account and halves it while a shocked market falls. In the paper record 16 of arm A's 17 filled orders were under a tenth of the arm.

ChatGPT's review of the proposal the same night: accept as an observe-only experiment; 1.00 % as the baseline and 1.25 % as the challenger; measure the loss at the highest price the order may pay, with costs; record the picks the size rule leaves out apart from the size result; keep A, L and M as they are.

## What

| Arm | A name's ticket | The most its stop may lose |
|---|---|---|
| A (unchanged) | the plan's own shares | the plan's 1 %, halved in a falling shock |
| P | 10 % of the arm's value | 1.00 % |
| Q | 10 % | 1.25 % |
| R (the owner's rule as said) | 10 % | no limit |

- P, Q and R place A's own orders: the same names, days, limits, stops, exits, cash floor, commission and dividends.
- Whole shares at the limit. A pick waits when its ticket would be under 9 %, when the arm holds nine names, when the cash over the floor does not pay 9 %, or, in P and Q, when the loss at the stop is over the ceiling (from the limit, both commissions counted).
- A session's orders are decided before its open, in the plan's order, from the names held, the value and the cash at the last close. Each order placed keeps its place among the nine names and its cash at the limit whether or not it fills.
- The shares are the target's, or as many as the cash over the floor pays at the limit with the commission; the 9 % and the ceiling are read on those shares, in exact decimals.
- The plan's half size in a falling shock is not applied.
- Two sections on the Paper_Book page: the whole book, and the plans from 23 Dec 2026. A table shows what the size did; a second one lists every pick an arm left out or filled differently from A, in either direction, with both results. The forward section starts on 23 Dec with or without a pick.

Switch: `TFB_PAPER_SIZE` off (the code's default, 1.8.0 row for row) or on (the workflow). Rollback: set the repository variable to `off`.

## Checked on the real record before the merge

The new code was run on the archived plans and bars to 18 Dec 2026. Arm A came out as on the live page of 21 Dec: return, largest fall, filled, closed and won.

| Arm | Return % | Largest fall % | Filled | Closed | Won | Invested % | Average planned loss % |
|---|---|---|---|---|---|---|---|
| A | -2.78 | -5.36 | 17 | 11 | 2 | 61.8 | 0.70 |
| P | -4.43 | -6.07 | 14 | 10 | 2 | 66.4 | 0.91 |
| Q | -4.43 | -6.07 | 14 | 10 | 2 | 66.4 | 0.91 |
| R | -2.55 | -5.93 | 16 | 10 | 2 | 68.1 | 0.97 |
| SPY | -3.11 | -9.26 | | | | | |

These outcomes were known when the arms were defined. The gap between R and the two ceilings is one name that rose after both had left it out. It is a description of 28 sessions, not a finding.

## Changed after ChatGPT's review of c62327a5 (HOLD)

| # | Finding | Change |
|---|---|---|
| P1-1 | An order filled later in the session could take the place or the cash of one filled at the open | A session's orders are decided before its open; each keeps its place and its cash |
| P1-2 | Cash was read at the fill price, and the ceiling on shares the cash did not pay | Shares the cash pays at the limit first, then the 9 % and the ceiling |
| P1-3 | A ticket of exactly 10 % lost a share to float rounding, one of exactly 9 % waited | Exact decimals |
| P1 (fc615641) | The ninth fill read its shares again with float division and could buy seven of the eight reserved | The shares reserved are the shares bought; a reservation that does not cover its order stops the run |
| P2 | A name bought and stopped the same day was not counted as held | Counted at the entry |
| P2 | Later differences caused by an earlier exclusion were not shown | Every difference from A, in both directions |
| P2 | The forward section waited for a pick | It starts on its day |
| P2 | Old rows could stay on a tab longer than 2,050 rows | Every row of the tab is written or cleared |

Returns, falls and fills of the whole book are the same before and after these changes; two picks now wait for cash where they waited for a place.

## How it will be read

- Only the forward section counts, and not before 30 closed trades in each of P, Q and R and 120 sessions.
- The question is the size alone: return after costs, largest fall, share invested, and what was left out.
- No size of the live plan follows from this record alone. A change of the live size needs a registered comparison and the owner's word.

## Tests

`tests/test_paper_book_v190_size.py`: the size rule at its boundaries, the arms against A, the cash and the nine names, the tables, a whole run with the switch off and on, the forward window, the public log (counts only), the version, the pin and the CI lane.
