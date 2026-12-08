# Commit Sheet — paper_book 1.6.0 [FEE-SCHEDULE]: each order pays the broker's own schedule (8 Dec 2026)

## Why

Owner, 8 Dec 2026, 14:37 Riyadh: pasted the broker's commission table (Derayah Global).

- **US shares:** USD 0.0199 a share, at least USD 1.99 an order, plus 15 % VAT. The broker's own example: 100
  shares cost 1.99 + 0.30 VAT = 2.29.
- **The other listed markets:** 0.199 % of the value, with a minimum in the local currency (EUR 19.9, GBP 19.9,
  JPY 1,990, HKD 199 …), plus VAT.
- **Currency conversion:** 2 basis points, at least USD 4.99, plus VAT.

What the code already did:

- **The Daily Plan's cost check** (daily_plan 1.25.0, `TFB_PLAN_FEE_*`) already uses the US schedule exactly:
  `2 × max(1.99, 0.0199 × shares) × 1.15`. For 100 shares one side is 2.2885, the broker's 2.29.
- **The paper book did not.** It charged one flat amount an order — the account's median from `_IBKR_Fills`, else
  1.99 without VAT. An order of 300 shares paid what an order of 20 pays, and the default left the VAT out.

## What changes

`TFB_PAPER_FEE`: `schedule` in the workflow, `flat` as the code's default (= 1.5.0, value for value).

- **The rule:** with `schedule`, an order of n shares pays
  `max(TFB_PLAN_FEE_MIN_USD, TFB_PLAN_FEE_PER_SHARE_USD × n) × (1 + TFB_PLAN_FEE_VAT_PCT / 100)` at USD 3.75.
- **One schedule for both:** these are the Daily Plan's own Variables, and the workflow passes the same Variables
  with the same defaults.
- **Where it applies:**
  - every buy and every sale of arms A, B, E, F, J and K;
  - arm K's index trades — a sale to pay an order, and the sweep of idle cash. A sweep still waits when its fee is
    over 0.25 % of it.
  - arm D's one SPY order.
- **Buy size:** a buy is sized with the fee of the plan's own order size, an upper bound, and then pays the fee of
  the shares it bought.
- **The page:** names the schedule (with 2.29 as the smallest order's fee) and the account's median from
  `_IBKR_Fills` beside it, as a check.

## What the table says about buying outside the US (read 8 Dec, FX from EODHD)

Round trip: a buy and a sale, VAT included, with no conversion fee and no exchange tax.

| Ticket (USD) | US share at $50 | Europe (EUR) | UK (GBP) | Japan (JPY) | Hong Kong (HKD) |
|---|---|---|---|---|---|
| 1,000 | 0.46 % | 4.97 % | 5.95 % | 2.85 % | 5.84 % |
| 2,500 | 0.18 % | 1.99 % | 2.38 % | 1.14 % | 2.34 % |
| 5,000 | 0.09 % | 0.99 % | 1.19 % | 0.57 % | 1.17 % |
| 10,000 | 0.09 % | 0.50 % | 0.60 % | 0.46 % | 0.58 % |

Costs the table does not include:

- **Currency conversion:** every conversion costs at least USD 5.74 with VAT, so about 11.5 for the round trip.
- **Exchange and regulatory fees and taxes:** the broker passes these on.
- **The floor:** above its minimum, a non-US order still pays 0.46 % round trip, about five times the US rate on
  tickets of USD 2,500 or more.

India, South Korea, Taiwan and Malaysia are not on the Derayah Global list at all. So the right
route to those markets is the US-listed dollar fund — INDA, EWY, EWT, EWM, and VGK / EWJ for Europe and Japan —
at the US schedule. That is what the system already does:

- The Daily Plan buys only US listings in dollars (daily_plan 1.33.0).
- The Markets Board names each market's US fund (markets_board 1.5.0).

The account type (Derayah Global, not Plus) also rules out short sales, margin, futures, CFDs, warrants and debt
instruments. The system proposes none of them.

## Tests

- `tests/test_paper_book_v160.py` (new, in the lean CI lane after `test_paper_book_v150`):
  - S1: the schedule against the broker's example; the minimum up to 100 shares; 300 shares paid per share.
  - S2: `flat` is value for value with 1.5.0.
  - S3: a large order pays its own fee on the buy and on the sale; a small one pays the minimum.
  - S4: arm D buys SPY with its own order's fee; arm K's index trade pays its own and keeps the floor.
  - S5: the switch, the shared Variables, the workflow, the version, the pin and the CI lane.
- Every suite that reads the CI file, the deployment pins or the paper book: 2,555 passed, 27 skipped.

## Rollback

Repository Variable `TFB_PAPER_FEE=flat`. That gives the 1.5.0 book.
