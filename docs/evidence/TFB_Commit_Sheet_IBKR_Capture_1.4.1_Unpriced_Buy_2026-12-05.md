# Commit sheet: ibkr_capture 1.4.1 [UNPRICED-BUY]

Date: Sat 5 Dec 2026, midday, Riyadh.

A correctness fix in the reader of the read-only IBKR capture. No rating, gate, order or schedule changes. No Render
deploy: the plan pages run in GitHub Actions and import the reader from the repository.

## Why

Outside review by ChatGPT, 5 Dec 2026, finding 1, rated critical: "fix the cash reservation before funding a new
buy. Any working buy order that cannot be priced makes the reservation unknown, and it cannot raise the cash
available."

Verified in the code. `reserved_usd()` added price x shares for every working buy and called the answer complete
whenever a price was present. Its only test of a price was `is None`, so:

| A working buy whose price was | Held before 1.4.1 | Complete? | What the plan pages did |
|---|---|---|---|
| missing | nothing | no | did not use the broker's cash (correct) |
| 0 (a market order sent with a zero limit, a field read as 0) | nothing | **yes** | showed that cash as free |
| below 0 (a malformed field) | **less than nothing**: it lowered the other orders' reservation | **yes** | showed more cash free than there is |
| not a number, or infinite | NaN or infinity | yes | an unreliable figure |

The same held for the orders whose description cannot be read (1.4.0): an unread buy with a limit of 0 or below
counted as fully priced.

## The fix

A new check, `_usable(x)`: a finite number above zero (a bool, a string, NaN or infinity is not usable). In
`reserved_usd()`, a working buy, read or unread and possibly a buy, adds price x shares only when both its price and
its share count are usable. Otherwise it adds nothing and makes the answer incomplete.

Both plan pages already handle an incomplete answer:

- the daily plan (`capture_cash`) returns no broker cash, with the reason "a working buy order has no limit price,
  so the cash it holds is not known";
- the Today Action Plan (`apply_capture`) sets the broker's cash to none, and the funding check falls back to the
  cash ledger and says why.

So the fix needs no change in either page. Every other key and result of the capture is unchanged; a usable buy
holds exactly what it held before.

## Read on the live account

A read-only check of the working orders at IBKR on 5 Dec (no order placed, changed or cancelled): no working buy
order, so neither page showed a wrong cash figure today. The fix closes the path before the next buy is queued.
Orders with status REPLACED are working orders at IBKR; the reader already treats them as working (unchanged,
covered by an existing test). The repository is public: no names, counts of shares or amounts here.

## Checks

| Check | Result |
|---|---|
| tests/test_ibkr_capture_v141_unpriced_buy.py | new, 30 passed |
| tests/test_ibkr_capture.py and tests/test_ibkr_capture_v140_unread.py | 22 passed (their version checks now accept the current version and its pin) |
| The plan pages' and consumers' test files (daily plan, Today Action Plan, cash cells, consistency check, exit plan, manifest pins) | 222 passed |
| The 39 test files that read `ci.yml` | 904 passed, 2 skipped |
| Hand mutants | 12 of 12 caught |
| ruff `E9,F63,F7,F82` | clean |
| `scripts/audit_repository_workflows.py` | errors=0 warnings=0 |

Mutants caught: a price of 0 accepted, a bool accepted, infinity accepted, a string accepted, the share count of a
read buy not checked, the read buy back to the old rule, the read buy's "incomplete" dropped, the share count of an
unread buy not checked, the unread buy back to the old rule, an unread order with no side skipped, `skip` ignored,
the version.

## Rollback

Revert the commit. There is no switch: the old behaviour is the defect.

## Files

| File | Change |
|---|---|
| scripts/ibkr_capture.py | 1.4.0 -> 1.4.1: `_usable()`, the two checks in `reserved_usd()`, the docstring |
| tests/test_ibkr_capture_v141_unpriced_buy.py | new, 30 tests |
| tests/test_ibkr_capture.py, tests/test_ibkr_capture_v140_unread.py | the version checks follow the current version |
| scripts/verify_deployment.py | the pin: ibkr_capture 1.4.1 |
| .github/workflows/ci.yml | 1.1.132: the new test file in the lean lane |
| docs/evidence/ (this sheet) | new |
