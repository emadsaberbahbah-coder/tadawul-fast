# TFB Commit Sheet — paper_book 1.4.0 [CAPTURE] (each arm on the market's rising and falling days; arm K, idle cash in the index)

Date: 2026-12-03 (Thursday) · Lane: research page only (Paper_Book) · Observe only · No order, plan, gate, Render or Apps Script change

## Why
Owner, 3 Dec 2026 at 15:02 Riyadh (has the system become better: holding in a fall and rising more than the market in a rise?) and 15:08 (look for better opportunities and redesign so the return is above the market's).

The real account was read day by day against SPY from its full funding (13 Aug to 2 Dec, 78 sessions):

| | Market | Account |
|---|---|---|
| Average day when the market rose (34 days) | +0.81% | +0.21% |
| Average day when the market fell (44 days) | −0.71% | −0.27% |
| Whole period | −4.12% | −4.82% |

It takes about a quarter of a rising day and a third of a falling day. About a third of it (cash, and one name under a cash offer) cannot rise with the market at all.

The paper book showed each arm's return and never how the arm behaved on the two kinds of day, which is how the owner states the goal. And nothing measured what the plan's unused cash costs when the market rises: 11 of arm A's 23 orders had filled by 2 Dec.

This is step 1 of the redesign note of 3 Dec. It measures; it changes no rule.

## What
**`scripts/paper_book.py` 1.4.0.**

**A new section, EACH ARM ON THE MARKET'S RISING AND FALLING DAYS.** SPY's own day (its dividend-adjusted close against the session before) says which kind of day it was; a day it did not move is neither. Per arm: the days of each kind, the arm's average day on each, and the share of the market's average day it took. Under 10 days of each kind the reading is "too few days to read". With enough it says only which share is larger. An arm is better on this measure only when it takes more of the rising days than of the falling days.

**Arm K.** A's own orders, exits and cash floor. The cash above the floor is held in SPY.

- Every index trade is at a session's open, on what was known before it.
- Cash is raised for the day's orders at their limits, whether or not they fill later: a DAY limit order needs its cash. The order's own commission and the sale's are both raised, in whole shares.
- What is left over the floor is bought in whole shares. A purchase whose commission is over 0.25% of it waits.
- The index is sold only to pay an order, never to refill a floor that grew with the arm's value.
- Each index trade pays the account's commission. A dividend of the index grows the shares, as in every position.

One line under the section says how many times K bought and sold the index, what it holds in it, and K's value less A's.

**Also:** K in the whole-book window, the orders, the closed trades and the daily values; the page header and the reading notes; one counts-only log line (`days: SPY rose on N and fell on N of the session(s) scored; arm K traded the index N time(s)`). `scripts/verify_deployment.py` pins 1.4.0. `.github/workflows/paper_book.yml` gains a header note only.

## Nothing about A to J changes
The version on main (1.3.0) and this one, side by side on 600 random books: arms A, B, C, D, E, F and J gave the same daily values, cash and 52,879 order results (13,352 filled), and the A AGAINST F and A AGAINST J sections printed the same rows.

## Evidence
- `tests/test_paper_book.py`: 50 cases (7 new, P14), passing on Python 3.11 and 3.13.
- **With a flat index and no commission, K is A exactly**: the same orders, fills, shares, exits and daily values on 40 random books, some of which sell the index to pay an order. So K's index trades neither create nor lose money of their own; any difference from A is the index's move and the commissions.
- **K never spends cash it does not have**: on 40 random books with a moving index and the account's commission, its cash is never negative, its index shares never negative, and every fill is between one share and the plan's.
- What the other new cases hold:
  - the two kinds of day by the adjusted close; a flat day is neither; the mean, not the middle day; ten of each kind, not ten in all;
  - K's first purchase is at the first open after the start, in whole shares, at the open and not the close or the low;
  - the 0.25% limit at its edge (0.29% waits, 0.25% and 0.22% buy);
  - the sale for an order: the shortfall at the limit plus both commissions, rounded up to whole shares, at a limit where either commission alone would sell one share fewer;
  - an order that does not fill still had its cash raised, and the index is bought back the next open: three commissions lost, nothing else;
  - an order for a name with no bar, or already held, raises no cash;
  - a whole run with an index that rises on five days and falls on four: the market's row, arm D near 100% of both, K taking more of a rising day than A, and the log's counts.
- Hand mutants: 62 of 62 killed (the first run left 14 alive, all gaps in the cases, now closed).
- Paper book, rebound watch, manifest-pin, workflow and CI harnesses on Python 3.11: 188 passed, 4 skipped. `ruff --select E9,F63,F7,F82`: clean. Workflow audit: 0 errors, 0 warnings.

## How to read it when it has run
- **Too few days for two more weeks.** 17 sessions are scored today; the reading needs 10 rising and 10 falling days.
- **K is not a recommendation to hold the index.** It answers one question: what the plan's idle cash costs or saves. In a falling market K is expected to do worse than A. That is the measure working.
- **The share of a falling day can be negative.** An arm that rose on the market's falling days took a negative share of them.

## Not covered
- **No live run yet.** The first run on main after the merge writes the page.
- **K reserves cash at the limit for every order placed.** An account that can buy first and sell the index after the fill would lose less to unfilled orders. The stricter reading is used.
- **The role tags and the participation sleeve** of the redesign note are later steps.
- **The job's display name** in the workflow still says "five arms".

## Rollback
`git revert`: K and the section leave the page; A to J are as they are now. Or repository variable `TFB_PAPER_BOOK=off`.
