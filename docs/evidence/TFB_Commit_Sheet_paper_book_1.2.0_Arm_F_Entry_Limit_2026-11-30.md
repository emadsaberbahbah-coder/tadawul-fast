# Commit sheet: paper_book 1.2.0 (arm F, the same picks at the plan's entry price)

Date: 2026-11-30 · Branch `paper-book-entry-limit-30nov` from `main` b0ba71f

## Why

On 30 Nov 2026 the owner asked, at 12:04 Riyadh, whether the day's buying prices were the best ones or whether a
further fall was expected. The day's orders were then moved from the top of the entry zone (the entry x 1.01) down to
the plan's entry price. At 13:13 the owner said (in Arabic) to start all the required improvements of the afternoon
review; this is its item "order limit = the plan's entry".

Nothing measured which limit earns more:

- a lower limit pays less on every fill;
- a lower limit misses the picks that never come back to it, and some of those are the ones that run.

The paper book's arm A already places every pick with a DAY limit at the top of the zone. This build places the same
picks at the entry price beside it, so the two limits are scored on the same prices.

## What it does

`scripts/paper_book.py` 1.2.0 adds a sixth arm:

| Arm | What it holds |
|---|---|
| F | Arm A's own orders: the same picks, shares, stop, first session, cash floor, commission and exits. The only difference is the DAY limit: the plan's entry price instead of the top of the entry zone. |

- A pick the plan did not order (its status) is not ordered by F either, with the same reason.
- A plan row with no entry price reads "not ordered: the plan row has no entry price".

The page gains one section, **A AGAINST F - the same picks under two limits**:

- one row a limit: picks tried by both, filled, fill rate, closed, won, P/L, average P/L of a filled order;
- "Filled by A only": the picks whose price did not come back to the entry, and what they did afterwards. A positive
  number is what the lower limit missed; a negative one is what it avoided;
- "Filled by both": how much less F paid on average;
- one reading line.

Only the picks **both arms tried** are counted. A pick counts as tried when its order met the session's prices: it
filled, or the price itself left it unfilled. A pick one arm skipped for its own reasons (its cash floor, a holding of
the arm, a missing price bar) is left out, so the arms' cash does not tilt the reading.

A pick is also left out when one arm's cash bought it short of the plan's shares (Codex P2 on #1131): nine shares
against ten is a difference of exposure, not of the limit. The page counts these in a "Left out" line.

The reading says "too few orders to read: N of 20" until 20 picks have been tried by both. After that it states the
difference in SAR and ends "observe only - no order or plan reads this".

F is also added to the whole-book window, the orders table and the daily values. Windows 2 and 3 keep their four and
five arms. A, B, C, D and E are unchanged.

## What does not change

- No order, plan, gate or other page reads the paper book. The limit the Today Action Plan prints is unchanged.
- The workflow's triggers, steps and variables are unchanged (its header only).
- The public run log still prints counts only. The new line is
  `limits: N pick(s) tried by both arms; A filled X, F filled Y`.

## Files

| File | Change |
|---|---|
| `scripts/paper_book.py` | 1.1.0 -> 1.2.0: `ARMS`, `BUYING`, `ARM_NAME`, `arm_orders` (F), `tried`, `limit_compare`, `limit_reading`, the page section, the log line |
| `tests/test_paper_book.py` | P11: five new tests; the fixture's picks get an entry price; version and section numbers |
| `scripts/verify_deployment.py` | pin `paper_book` 1.2.0 |
| `.github/workflows/paper_book.yml` | header 1.2.0 (comment only) |

## Tests

- `tests/test_paper_book.py`: 29 pass (23 before, 6 new).
- 18 hand mutants of the new code: 17 killed. The one left alive is equivalent (it sums the P/L of unfilled orders,
  which is always nothing).
- The new tests cover: F's limit and its own "not ordered" reason; a pick both fill, each at its own limit; a pick
  that opens inside the zone and never reaches the entry; the tried-by-both rule against the arm's own skips; a pick
  one arm's cash bought short; the 20-pick boundary; the direction of the reading; the page section and the public log.

## After the merge

- The next Paper Book run writes the new section. No variable or switch is needed.
- Rollback: revert the commit (F is then gone from the page), or `TFB_PAPER_BOOK=off` for the whole book.
- Review: when the reading has 20 picks tried by both, compare the two limits in the weekly review. Changing the
  limit the Today Action Plan prints stays the owner's decision.

Not a licensed financial adviser; the owner decides and executes every trade.
