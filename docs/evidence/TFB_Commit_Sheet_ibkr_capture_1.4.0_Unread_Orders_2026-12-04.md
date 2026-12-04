# Commit sheet: ibkr_capture 1.4.0 [UNREAD]: an order whose description cannot be read still holds cash

Date: Fri 4 Dec 2026, evening, Riyadh.

Owner's message (20:07, in Arabic) passed on a second outside audit. Its first item (E01): the cash the plan pages
show for new buys depends on reading an English description of each order.

## Why

Reproduced on main (`322bb8d2`), with 1,000 USD of cash and settled cash:

| The working buy's display text | Orders read | Cash held | Cash the plans show |
|---|---|---|---|
| `BUY 10 DEMO LMT 50.00` | 1 | 500 USD | 1,875 SAR |
| `DEMO - 10 shares` (same status, type, side, shares, limit) | 0 | 0 USD | 3,750 SAR |

`parse()` took the symbol - and with it the whole order - from IBKR's display text, and skipped an order whose text
did not match. `reserved_usd()` counted only what `parse()` kept and reported itself complete. The capture carries no
separate symbol field, so the text is the only place the symbol is.

## What

- An active order whose text cannot be read is kept under `"unread"`. Its side, type, shares and limit come from the
  structured fields. `"n_unread"` counts these orders.
- `reserved_usd()` also counts every unread order that is, or may be, a buy (side BUY, or no side given), at its
  limit.
  - The symbol is unknown, so the `skip` list cannot exclude it. The cash is understated rather than overstated.
  - An unread buy with no limit, or no share count, makes the answer incomplete. The Daily Plan then waits or uses
    the cash ledger; the Today Action Plan reads the funding as unverified, as for a buy with no limit before.
- Every other key and value is unchanged. A capture whose orders all read gives exactly 1.3.0's values.

Not changed: an unread day order is not seen by the Daily Plan's day-order rule, and an unread SELL stop is not tied
to a holding. Both are counted, so a later page can say that an order could not be read.

## Files

| File | Change |
|---|---|
| scripts/ibkr_capture.py | 1.3.0 -> 1.4.0 |
| scripts/verify_deployment.py | the version pin |
| .github/workflows/ci.yml | the new test file in the lean lane |
| tests/test_ibkr_capture_v140_unread.py | new: U1-U4, 6 tests (the audit's case on both plans) |
| tests/test_ibkr_capture.py | the version check accepts 1.4.0 |

## Evidence

- `tests/test_ibkr_capture_v140_unread.py`: 6 passed.
- Every suite that imports the capture: 254 passed.
- Hand mutants: 9 of 9 killed.
- ruff (E9, F63, F7, F82): clean. Workflow audit: 0 errors, 0 warnings.

## Deploy

No deploy step and no variable. The Daily Plan and the Today Action Plan run from GitHub Actions on main.
