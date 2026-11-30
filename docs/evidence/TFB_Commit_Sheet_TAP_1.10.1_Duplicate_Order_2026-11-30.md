# Commit sheet: today_action_plan 1.10.1 [DUPLICATE]: two working buys for one pick read "Cancel the duplicate"

Date: Mon 30 Nov 2026, afternoon, Riyadh.

Owner's request (13:13, in Arabic): start all the improvements of the 30 Nov review. This is improvement 2.

## Why

On 30 Nov one order instruction was submitted twice, 9 seconds apart, on two occasions. The pick then had two working
DAY buys, each of the plan's size. Filled together, they would have bought twice the plan.

1.10.0 added the two orders up and read "Reduce the buy order ... from <2n> to <n> shares". That asks to edit an order
when the remedy is to cancel one.

## What

A pick has a duplicate when two or more working buys together are over the plan's size by a share or more. The same
ONE step (kind REDUCE ORDER) then reads:

> Cancel the duplicate: <k> buy orders for <SYM> are working at IBKR (<total> shares in all); the plan sizes <n>. Keep
> one order of <n> shares and cancel the other.

- With three or more orders it ends "cancel the other <k-1>".
- When no single order is of the plan's size and one is bigger, it ends "Keep one order, reduce it to <n> shares,
  and cancel the other."
- When every order is smaller than the plan, it ends "Keep one order, raise it to <n> shares, and cancel the other."
  (Codex P2 on #1128: two orders of 15 against a plan of 24 cannot be reduced to 24.)
- The reason starts "The same buy is working more than once; filled together they would buy more than the plan sizes."
- The order status reads "<k> WORKING orders at IBKR: <total> share(s) at <limit> - duplicate, keep <n>".

Unchanged:

- The cash counts the plan's shares, as in 1.10.0.
- One bigger order still reads "Reduce the buy order ...".
- Two orders that together are within the plan's size are a split order.

Wording only. The switch is 1.10.0's `TFB_TAP_ORDER_SIZE`; `off` gives 1.9.0. New PURE helpers: `order_duplicate`,
`duplicate_text`.

## Files

| File | Change |
|---|---|
| scripts/today_action_plan.py | 1.10.0 -> 1.10.1 |
| scripts/verify_deployment.py | the version pin |
| tests/test_tap_v1101_duplicate.py | new: D1-D2, 7 tests |
| tests/test_tap_v1100_order_size.py, tests/test_today_action_plan.py | version pins |

## Evidence

- `tests/test_tap_v1101_duplicate.py`: 7 passed.
- The three Today Action Plan suites together: 75 passed.
- Hand mutants: 7 of 7 killed.

## Deploy

No deploy step. The script runs from GitHub Actions on main. No ENV or Variable change is needed.
