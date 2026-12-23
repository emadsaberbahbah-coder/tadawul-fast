# exit_plan 1.16.0, today_action_plan 1.20.1, decision_receipt 1.0.1 and market_regime 1.1.2: what was not read gives no action

23 December 2026. Found on the live system by a read-only check after the night's merges. Reviewed by ChatGPT six times: at 5dd68ec4
(HOLD, eight cases; cut down to the protection alone as it asked), at 9aad97b3 (HOLD, seven cases; the row no longer keeps any action
of an earlier run, as it advised), at 913ae7c5 (HOLD, seven more cases), at d280e91e (HOLD, seven more and a P2), at ea2c93a8 (HOLD,
eight more and a guard) and at 2cedd9e9 (HOLD, three blockers: two regressions of this branch against 1.15.0 and one failure of its own
guard). Each case is a test here. No rule, level or size changes.

## What happened

The Exit Plan gives one action for a close, the same in every run on that close. The two runs after the US close of 22 December (21:41
and 00:38 UTC) read that close: the market's state was "weak" and one holding read TAKE PROFIT. From 04:31 UTC the provider's daily chart
carried, for that session, an open, a high, a low, a volume and **no close**, on every US share asked and on the market's fund (seen in the
provider's own answer at 05:41 UTC, nine symbols). `parse_chart` drops a bar without all four prices, so with no word of it:

| | The runs after the close | The runs of 04:31 and 05:41 UTC |
|---|---|---|
| Daily bars to | 22 December | 21 December |
| US market state | weak on 22 December | in a shock and rising on 21 December |
| The holding | TAKE PROFIT | RAISE STOP, on the close before |
| The ledger row of the day | TAKE PROFIT, Bars To 22 December | replaced by a row of the older close |

The Today Action Plan copied the second reading into its steps and the morning e-mail said it.

## What changes

With `TFB_EXIT_EVIDENCE` = on (the default), a row gives **no action** when what its calculation needs was not read:

| What was not read | Before |
|---|---|
| The daily bars: none, or too few. A position only the broker knows, without an entry price | CHECK with a blank row; the day's ledger rows were dropped |
| A US share: the close of the last session the exchange's calendar has closed | the action of the older close, as if it were today's |
| A US share: a session of the calendar from 45 days before the purchase to the last bar - inside the answer **or before its first bar**, however far back (the purchase is the lot's own and, where the position's earlier record is read, the one that record was written for); or bars that end on a session the calendar has not closed | the next bar stood in for it: a close above the first target and back under the stop read HOLD; an answer that began late hid what it lacked; a session still open was a close |
| Any market: a close the ledger already holds for the security (a lot that inherited the position's record included) | the same, and the ledger went back a close |
| Any market: the adjusted close of a session in that span - or every adjusted close: a series that is missing whole establishes no factor | the bar was read on the factor 1.0 without a word, the lot was rebased by it, and the raised stop was written |
| A US share under `TFB_EXIT_STATE=enforce`: the market's states; the state of the last session; or its inputs - one of the **250 sessions of the exchange's calendar** that end on its day without a fund close, a fund close of a day the calendar holds closed, an adjusted fund close missing among them or all of them, the day's own VIX close | "the state rule changes nothing this run", or a state of today's date calculated on other inputs |
| A US lot bought on or after `TFB_EXIT_STATE_FROM`: the state of the session **before** its purchase, on its own 250 sessions | the state of an earlier session stood in for it, the lot got another first stop, and the ledger kept it |
| The ledger's own history of the position: "TP1 Reached = yes" first stands on a row that is not a TAKE PROFIT row | the page went on as if the half sale had been asked for and done |
| What became of a TAKE PROFIT: the run is of the close it was issued on and the position holds another number of shares than it was issued on - in the workbook, or at IBKR by a usable capture while the workbook still holds the old count; or the rule would give one and the ledger holds one for the position on an earlier close | half of what was left was asked for again, or the half sale a second time under a new lot key |
| The position's record, when the ledger holds it under another spelling of the symbol than the workbook now writes; or which row is the position, when the workbook holds the security under two symbols at once | the lot read as new: a first stop, and the half sale again; two rows issued, and the second run kept one |

One security has one name in these checks, however a tab writes it: `QQA` and `QQA.US` are one, `QQA.B`, `QQA.B.US` and `QQA-B.US` are
one - and never `QQAB`. The exchange's calendar (also for the bar of a session still open), the last close recorded and what was issued
are asked by that name, and the broker's capture is read the same way: the positions and stops of `QQA-B` and of `QQAB` are no longer
added up as one holding. A row written for shares that have all been sold belongs to an earlier position: neither its marks nor its
dispute run on into the next one.

Such a row:

- reads **CHECK** and opens with `NOT READ - <what> - <what follows>`, one sentence;
- carries nothing of the calculation, and nothing of an earlier run's action. A SELL, a half sale or a hold the ledger holds is not
  given again: whether it still applies to the position as it is now (its shares, its lots, the close it was issued on, the state rule
  that held it) cannot be told without the evidence;
- shows as Stop and as Was the **stop of record** as the ledger holds it - the highest for the lot, or for the position's earlier lot,
  on the basis of the ledger's last row; no factor of a run that lacked something rebases it - and nothing when the ledger holds none.
  A stop this run calculated is never shown in its place;
- is not set beside a level at the broker. The last column keeps the words that are judged on the shares and their cover alone: no
  stop, part covered, over covered, sold at the broker, not at IBKR, price not read, not known, by decision - also on a row without any
  stop, and on one without bars;
- opens with the sentence also when it is a position only the broker knows (a provisional row), and then names no first stop or target;
- is not written to the ledger.

The lots are read to the table's last row (1.15.0 read 600 rows). A class share that only the broker holds is listed under any of the
spellings the broker's key reads as one (`QQA.B`, `QQA-B.US`, `QQA B.US`).

The ledger: a row of the day gives way only to a row this run calculated whole, of the same security **and the same close**. A holding
that was not read keeps its rows; so does the first of two closes that fall on one Riyadh day (a half day, summer time): the action
issued on it stays in the ledger. **A TAKE PROFIT row gives way to a TAKE PROFIT row alone**: before any other action of its close it
stays, and that row is written after it. (1.15.0 dropped every row of the day that the run did not write again: one empty answer of
the provider emptied the day.) The grid is still written whole on every run; a preserved row is written back as it was. Of the rows on
the last day of a position's earlier record, the one published last is the predecessor. A ledger tab whose first row is not, cell for
cell, a header this module wrote - or whose rows hold a cell beyond that header's last column - stops the run before anything is
calculated.

The Today Action Plan (1.20.1): such a holding reads HOLD - Verify with what was not read, in one step. No stop is placed, raised or
added on it and nothing is sold. When the broker's confirmed stops do not cover exactly the shares held, the step says so, in the shares
IBKR holds and not the workbook's ("covers 260 of the 480 shares held there, and 220 have none"; "cover 150 shares and 120 are held
there, 30 more than it holds") - and only of a capture that confirms an order now by the Exit Plan's own rule: on one too old for an
open session it says that which stop orders work is not known. The order column counts the same way, on every row ("stop 85.00
working on 150 share(s), 30 more than the 120 held at IBKR"; "stop orders at IBKR not known (...)"). The sentence is found wherever it
stands in the Why, and the order column sets no level beside the broker's stop on such a row.
The day's receipt (1.0.1): its protection word counts that holding's stop with those that could not be read (UNKNOWN) and reports no
raise pending against it; a share without any stop stays a BLOCK. A holding the Exit Plan's state rule holds is held against that
rule's floor, where the Exit Plan reads the broker's stop as ALIGNED, and no longer against the first stop above the price.
market_regime 1.1.2: `read_states()` also says which sessions its two series were read on and on which of the fund's the adjustment was
not read; no label or state changes.

`observe` writes the words in front of the calculation and changes nothing; `off` is 1.15.0. The setting is in both workflows and in the
receipt step's list.

## The cases of the reviews, and where they are tested

| Review | The case | Test |
|---|---|---|
| 9aad97b3 P1-1 | A kept TAKE PROFIT sold another quarter after the position was halved; a kept SELL sold shares bought later | H1 (two) |
| P1-2 | A SELL was kept although the close it was issued on then read another price | H2 |
| P1-3 | The state of the session before the purchase missing: first stop 91 for 88, SELL, and 91 kept for good | H3 |
| P1-4 | A position only the broker knows: the provisional note stood before the sentence and the action page raised the stop | H4 (two), E10 |
| P1-5 | A kept HOLD without the state rule that held it: BROKER LOOSER, "raise to 91" | H5 (two) |
| P1-6 | Two lot keys kept rows on one day and the carried stop went back from 99.90 to 91.00 | H6 (three) |
| P1-7 | A lot the ledger never held showed the calculated trailing stop as its first stop and as Was | H7, E10 (the receipt) |
| P2 | No history or too few bars: the stop of record and the NOT READ count were lost | E4 |
| P2 | A ledger under an unknown header was overwritten; a damaged 21-column header read as a 17-column ledger | H9 |
| 913ae7c5 P1-1 | A close missing inside the bars became invisible when the next close arrived: HOLD at 91.00 for SELL at 108.11 | J1 (two) |
| P1-2 | A state dated today on a fund history with a hole, or without the day's VIX close: SELL for HOLD | J2 (two, through the chart parsers) |
| P1-3 | The half day: a second close on the same Riyadh day replaced the row that issued a TAKE PROFIT | J3 |
| P1-4 | A disputed TAKE PROFIT escaped through a changed lot key and its row was written over | J4 |
| P1-5 | A broker-only position without an entry price: CHECK under its note alone, "stop in place", one share of 240 covered | J5 (two) |
| P1-6 | An empty chart silenced OVER COVERED, NO STOP and PART COVERED | J6 |
| P1-7 | With no bars, the stop of record went back to the highest raw stop of an older dividend basis | J7 |
| P2 | The order column still said "below the plan's 91.00" on a row that was not read | J5 |
| d280e91e P1-1 | Two years of the fund, whole, read as holes on the closures of early 2025 (CHECK); 250 sessions whose first close was missing gave a calm state: SELL for HOLD | K1 (two), E2 |
| P1-2 | An answer that began after the purchase hid the sessions it lacked: RAISE STOP at 91.36, written, for SELL at 111.36 | K2 (two) |
| P1-3 | TAKE PROFIT on 240, 120 held, the same close read again: half of the rest. Five shares added: the row that issued it written over | H1, K3 (four) |
| P1-4 | The dispute of a position that had been sold stood on the next one after its own first TAKE PROFIT | K4 |
| P1-5 | The ledger under QQA.US and the lot written QQA: TAKE PROFIT again. QQA.B was no US share to the calendar: SELL on the older close | K5 (five) |
| P1-6 | The adjusted close of the purchase day missing: SELL at 91.06, written, for HOLD at 89.18. A chart without adjusted closes showed 91.00 where an empty one showed 89.18 | K6 |
| P1-7 | "150 of 240 covered" with 120 held; "260 covered, 240 held" with 480 held; "confirmed stop" on a capture too old for the session | K7 |
| P2 | A header without its last name read as the 20-column ledger, and the rows were written back without their 21st cell | K8 |
| P2 | The receipt reported a raise pending against the first stop on a row the state rule holds at its floor | `test_decision_receipt.py` (d4, the floor) |
| own | The fund's own adjusted close missing among the 250; a second TAKE PROFIT on a position whose new lot key is not carried; a state date past the calendar's table | K1, K3, E2 |
| ea2c93a8 P1-1 | Every adjusted close of the fund null: the state on raw closes, another action written. The holding's own, all null: SELL at 91 for HOLD at 89.18 | L1, E2 |
| P1-2 | A bound of 358 days taken from the request left out a close the calculation reads: REVIEW at 91.00, written, for SELL at 111.00 | K2 (the second) |
| P1-3 | A carried record rebased by the factor of its own purchase day, outside the new lot's 45 days: SELL at 91.00, written | L3 |
| P1-4 | CHECK showed 87.40 for a record of 89.18 (its basis applied twice) and 87.41 for one of 89.23 (the day before's factor) | L4 |
| P1-5 | `QQA.B` during the session: the session so far was its close, SELL with bars to that day | L5 (four) |
| P1-6 | 240 `QQA.US` and 100 `QQA`: two TAKE PROFIT rows, and the next run kept one | L6 |
| P1-7 | `QQA-B.US` and `QQAB.US` at the broker read as one: PART COVERED on 240 of 480 | L7 |
| P1-8 | The order column: "working on 150 share(s) of 240" with 120 held; "working" on a capture that confirms nothing | L8 |
| guard | The workbook still at 240, a fresh capture at 120: the TAKE PROFIT was repeated | L9 |
| 2cedd9e9 P1-1 | A regression: with the broker's two shares apart, a class share only the broker holds, written with a hyphen, was no share to `capture_lots` and stood on no row (1.15.0: PART COVERED) | M1 |
| P1-2 | The lots were read to row 600: a second symbol of the security on row 601 was not seen by the guard of L6 | M2 |
| P1-3 | A regression: adjusted closes that are a number and no list raised in `unadjusted_days`, and no holding was refreshed | M3 |

## The TAKE PROFIT of the close of 22 December

The ledger row of 23 December that 1.15.0 wrote on the bars of 21 December carries "TP1 Reached = yes"; the row that issued the TAKE
PROFIT was replaced by it. The row is left as it is. From this version that position reads CHECK on every run, with the stop of record,
and says: the mark first stands on the row of that day, which is not a TAKE PROFIT row, so the row that issued it is not in the ledger
and the history is inconsistent - verify the original decision and the broker's executions before any further sale (H8, J4). The half
sale is not issued again and nothing is inferred from the number of shares held. It stays so, under whichever lot key the position is
written, until the issuance record exists (below) or every share held was bought after that record ended.

## Not in this change

- The recovery of a close the provider does not give (its closing quote, or a second source, proven and with its origin kept in the
  ledger). Until then a US holding reads CHECK while a session its levels read has no close, and every US holding while one of the 250
  fund sessions behind the market's state has none - on the night above, and for as long as the provider's bar of 22 December stays
  without one (it was still without one at 07:57 UTC on the 23rd, for the fund and for the VIX; the 500 other fund sessions of the
  two years asked for were whole and adjusted).
- The record of a TAKE PROFIT: the close it was issued on, the shares it was issued for, its execution and its withdrawal. Until then
  the position above stays CHECK; a run of the issuing close with another number of shares reads CHECK until the next close; and with
  `TFB_EXIT_LOT_CARRY` not on (it is on), a lot whose new key does not carry the mark reads CHECK for as long as its rule would give
  the half sale.
- A year of bars is asked for. A lot bought more than about ten months ago lacks the sessions before its purchase and reads CHECK;
  the recovery is to ask for two years (ChatGPT: no bound of the request's stands in for evidence).
- A count at IBKR that is not the issuance's suspends the TAKE PROFIT only while a usable capture shows it: when that capture is too
  old for the session the workbook's count stands again and the instruction returns (as on 1.15.0; ChatGPT: to the recovery, with
  its case).
- The ledger is read to column U: a cell in a column beyond it is not seen (ChatGPT: to the recovery).
- The table of today's picks on the Exit Plan page (information: no page takes an instruction from it) is still calculated on the
  bars as they were read.
- The ledger keeps its last 3,000 rows. A position held until the row that issued its TAKE PROFIT is cut would read as marked
  without it; the issuance record is to exist before that.
- The fund is read two years back. A lot bought on or after the rule's first day whose purchase lies more than about a year back
  lacks the 250 sessions before it and reads CHECK; the verified state at the purchase is to be kept in the ledger before that
  (ChatGPT, agreed).
- The exchange's calendar on this page runs from 1 July 2025 to 31 December 2027; past it a state gives no action. A day the exchange
  closes without notice is a session of the calendar until `scripts/us_sessions.py` lists it: US holdings read CHECK from that day
  on until it does. A halt of one share for a whole session reads CHECK as a missing close does (ChatGPT, agreed).
- A share listed fewer than 45 days before its purchase has no bars for part of that span and reads CHECK: its listing day is known
  here from nothing but the answer itself.
- Another market's sessions are not known to this page: a share that is not US-listed is asked for the close the ledger holds and for
  its adjustments, not for each session.
- A purchase and a disposal of the whole position on the same day: a row of that day under the new lot's key counts as the new
  position's (ChatGPT, agreed: unresolved without evidence of their order).
- The same dropped bar in `market_regime.read()` and the Daily Plan's reading, `holding_read`, `core/market_condition.py`,
  `archive_market_series.parse_chart` and three older scorers.

Tests: `tests/test_exit_plan_v1160_evidence.py` (E1 to E11, H1 to H9, J1 to J7, K1 to K8, L1 to L9, M1 to M3; 87) and the floor case in
`tests/test_decision_receipt.py`. The three M tests fail on 2cedd9e9; 14 of the first 84 failed on ea2c93a8, 21 of the first 73 and the
floor case on d280e91e, 17 of the first 56 on 913ae7c5 and 30 of the first 45 on 9aad97b3. The older Exit Plan suites use bars that end weeks before their clock: their fixture sets the switch off. `exit_levels`
and `prior_row` are not touched, and the exit replay's registered rule digest is the same. Rollback: `TFB_EXIT_EVIDENCE=off`, or git
revert.
