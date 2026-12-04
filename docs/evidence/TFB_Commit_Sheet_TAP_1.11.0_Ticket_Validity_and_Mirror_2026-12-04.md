# Commit sheet: today_action_plan 1.11.0 [TICKET] [MIRROR] [STOP-UNREAD]: a buy only on a whole ticket; the v2 page read as a copy; a stop price not read is not a stop in place

Date: Fri 4 Dec 2026, evening, Riyadh.

Owner's message (19:37, in Arabic) passed on an outside audit of the decision path. Its first recommendation: fix
two conditions before raising any risk limit or changing the selection weights. They are the validity of the buy
ticket and the correctness of the price time. This sheet covers the ticket (audit item T01) and the description of
the Top 10 copy (T04). The price time is daily_plan 1.26.0.

## Why

Reproduced on main (`a66b603c`) with the plan's own functions:

| OPEN pick of the ledger | 1.10.1 decision | 1.10.1 instruction |
|---|---|---|
| 9 shares, 98-101, stop 90 | BUY / OK | Buy 9 shares ... place the stop at 90.00 |
| -2 shares | BUY / OK | Buy -2 shares ... |
| no upper limit, no stop | BUY / OK | ... between 98.00 and ; place the stop at . |
| range 98-95, stop 110 | BUY / OK | ... between 98.00 and 95.00; place the stop at 110.00 |

`_pick_decision` tested only that the share count was not zero. The plan's normal cut writes positive whole shares
and a stop under the range. An old, partial or damaged ledger row did not have to.

T04: with the final decisions on, Top_10_Investments_v2 fills 'Alloc SAR' / 'Buy qty' from this page's own
Final_Decisions (27_Decision_Pages_v2 1.4.0). This page read that copy back as the v2 page's own ticket. On 4 Dec
the NMM.US alignment row said "one Top 10 page shows no ticket" and the tile said "Top 10 pages size no ticket for
NMM.US". The copy was also counted as a page that agreed.

## What

[TICKET] An OPEN pick with a share count is checked first (`ticket_problem`, pure). A long buy needs:

- shares that are a positive number;
- a lower limit, an upper limit and a stop, each above zero;
- the lower limit at or under the upper limit;
- the stop under the lower limit.

A ticket that fails:

- reads WATCH: "Do not buy: the plan's ticket is not valid - <each fault>.";
- has control "VERIFY: the plan's ticket is not valid: <faults>" and a VERIFY step;
- has no quantity, limit, stop or cost on its Final_Decisions row;
- sets no cash aside, and is never sized as an order to reduce;
- turns a Top 10 page that sizes it into a DO NOT BUY step.

A buy already working at IBKR on such a pick stays named ("confirm at IBKR what was ordered before any new buy"), and
its order still holds its cash. A whole ticket reads exactly as 1.10.1. `TFB_TAP_TICKET` = on (default) | off (=
1.10.1). The workflow maps the variable.

[MIRROR] The v2 page is a mirror when a status line above its seats reads "ONE DECISION PER STOCK". Then:

- its seat reads "a copy of this page's order: <n> shares, <x> SAR";
- an OPEN buy is ALIGNED only when the main page sizes it on its own;
- the tile and the row use the same words per stock, e.g. "NMM.US: neither Top 10 page sizes it on its own
  (Top_10_Investments_v2 shows this page's order)";
- a copy of an earlier BUY on a name this page no longer buys still reads DO NOT BUY, and says it is an earlier order
  of this page.

When no Top 10 page sizes any of the names, the tile keeps 1.10.1's words. Wording and alignment only.

[STOP-UNREAD] (added 4 Dec, evening: second outside audit, item E02)

- The case: a holding of 10 shares has a plan stop of 95. One stop order covers 1 share at 96. A second covers 9
  shares, and IBKR's text for it gives no trigger price.
- 1.10.1 read this as "stop in place" (OK): `stop_cover()` adds up the shares and takes the lowest price it can read.
- Now the shares whose stop price is not read are counted apart (`broker_unread`). While there are any, the stop
  reads "unpriced":
  > Check the stop on <SYM> at IBKR: the trigger price of the stop on 9 of 10 shares could not be read (1 share at
  > 96.00). The plan's stop is 95.00.
- The order status adds "price not read on 9". A stop read below the plan still reads "low" first.
- When the capture (ibkr_capture 1.4.0, #1174) holds working orders whose text it could not read at all, one VERIFY
  step names them before any stop or buy is placed. Such an order may be a stop already working, and a second stop
  could sell more shares than are held.

## What the live page shows today

The live NMM.US ticket of 4 Dec (9 shares, 82.99-86.42, stop 78.72) is whole: its decision does not change. While
the v2 page carries its ONE DECISION PER STOCK line, the alignment row and the tile for NMM.US read the mirror words.

## Files

| File | Change |
|---|---|
| scripts/today_action_plan.py | 1.10.1 -> 1.11.0 |
| .github/workflows/today_action_plan.yml | 1.7.0 -> 1.8.0: `TFB_TAP_TICKET` |
| scripts/verify_deployment.py | the version pin |
| .github/workflows/ci.yml | the new test file in the lean lane |
| tests/test_tap_v1110_ticket.py | new: K1-K3, M1-M3, S1-S3, 38 tests |
| tests/test_today_action_plan.py, tests/test_tap_v1100_order_size.py, tests/test_tap_v1101_duplicate.py | version checks accept 1.11.0 |

## Evidence

- `tests/test_tap_v1110_ticket.py`: 38 passed.
- The four Today Action Plan suites and every suite that imports the script: 375 passed, 6 skipped.
- Hand mutants: 23 of 23 killed for [TICKET] and [MIRROR], and 12 of 12 for [STOP-UNREAD].
- ruff (E9, F63, F7, F82): clean. Workflow audit: 0 errors, 0 warnings.

## Deploy

No deploy step. The script runs from GitHub Actions on main. No variable needs setting; `TFB_TAP_TICKET=off` is the
rollback.
