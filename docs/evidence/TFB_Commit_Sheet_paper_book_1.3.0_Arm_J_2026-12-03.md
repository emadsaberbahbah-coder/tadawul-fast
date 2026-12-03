# TFB Commit Sheet — paper_book 1.3.0 [ARM-J] (the same entries sold under their 21-session average; each arm's trades in money)

Date: 2026-12-03 (Thursday) · Lane: research page only (Paper_Book) · Observe only · No order, plan, gate, Render or Apps Script change

## Why
Owner, 3 Dec 2026 at 13:07 Riyadh (an external growth review added to the assessment) and 13:13 (if any other update is required, make it).

The review's exit is: hold a name while it closes above its 21-session average, leave when it closes under. It was read back the same day on TFB's own bullish calls (422 calls, 133 names, 29 Jun to 23 Nov, the 8% stop in both readings):

| Exit | Mean result | Calls that rose | Average gain | Average loss | Sessions held |
|---|---|---|---|---|---|
| The close of the 21st session | +0.96% | 49.5% | +7.93% | −5.88% | 18.9 |
| The first close under the 21-session average | +0.51% | 39.6% | +4.65% | −2.21% | 7.7 |

Smaller losses, fewer wins, a lower mean over 21 sessions. On the 151 calls with 63 sessions of prices the order reverses: +1.45% trailing on the average against +0.37% held for 63 sessions.

A read-back is hindsight, sold at the signal's own close, and not on the plan's picks. Nothing measured the exit forward. And the page showed each arm's value and return, not what its trades made and lost in money, which is what tells a rule that cuts losses from one that lives on a few large gains.

## What
**`scripts/paper_book.py` 1.3.0.**

**Arm J.** A's own orders: the same picks, shares, DAY limit at the top of the entry zone, stop, session and cash floor. Only the exit differs:

- From the session after the fill, the first close under the average of its last 21 closes sets a sale. The fill day's own close is not a signal, as the stop is not tried on the fill day.
- The sale is at the next session's open. That is the price an order placed after the close would get; the close that gave the signal is not a price anyone could have sold at. This is stricter than the read-back above.
- The average is of dividend-adjusted closes on one price basis. A dividend is not a fall under the average. With fewer than 21 closes the average is not read that session, and the page says for how many entries.
- The stop is A's, and a gap under it leaves at the open as before. No position crosses a price-basis change, as in every arm.
- J has no horizon. A name that stays above its average is held, so J can still hold a name when the plan picks it again; that pick is then A's alone.

**A AGAINST J (new page section).** Only the entries both arms bought at the same shares are compared: closed, still open, won, P/L, the average result an entry and the sessions held. Entries only one arm bought are counted beside it, not compared, and so are entries both bought at different shares. Under 20 entries the reading is "too few orders to read", and it is never a rule.

**THE CLOSED TRADES OF EACH BUYING ARM, IN MONEY (new page section).** For A, B, E, F and J: closed, won, lost, the average gain, the average loss, their ratio, the P/L, the share of all gains the three largest made, the P/L without them, and the sessions held. An open position is not a trade yet.

**The bars** are read from 45 days before the first plan (10 before), so the first positions have their 21 closes. In the archive today every one of the 22 pick rows (12 names, 10 Nov to 2 Dec) has 30 to 33 closes in the 45 days before its plan day, and none crosses a price-basis change.

**Also:** J in the whole-book window, the orders and the daily values; the page header and the reading notes; one counts-only log line (`exits: N entr(ies) bought by both arms; A closed N, J closed N`). `scripts/verify_deployment.py` pins 1.3.0. `.github/workflows/paper_book.yml` gains a header note only: same triggers, variables and steps.

## Nothing about A, B, C, D, E or F changes
- The version on main and this one were run side by side on 600 random books (missing bars, price-basis changes, dividends, short cash, rebound lists, every plan status): arms A to F gave the same daily values, the same cash and the same 38,640 order results (10,243 filled), and the A AGAINST F section printed the same rows.
- The existing 29 cases pass with only their pinned text moved (the title, the version, the section numbers, the first date of the bars read).

## Evidence
- `tests/test_paper_book.py`: 42 cases (13 new, P12), passing on Python 3.11 and 3.13. Invented names only.
- Arm J against an independent reference written from the rule alone: 4,000 random single orders, the same fill, exit price and exit day in every one (1,574 sold under the average, 504 stopped, 185 gapped under the stop, 110 closed at a basis change, 891 still open, 47 open with the sale set, 689 not filled).
- What the new cases hold:
  - the average is the mean of the last 21 adjusted closes on or before the day, on one basis; 20 closes are not an average;
  - J's orders are A's (the zone-top limit, not F's entry price), as its own rows;
  - the first close under the average is sold at the next open, not at that close and not at the low; a close equal to the average is held;
  - the fill day's close is not a signal; J outlives A's horizon; the average is of 21 closes whatever the horizon; the day's own close is in its average;
  - the stop and the gap under it are A's, to the same price and day; a signal followed by a gap under the stop is one sale at that open;
  - a short history is not read and is counted; a dividend does not sell and a real fall of the adjusted close does;
  - the sale waits for the next bar; a signal on the last session reads "to be sold at the next open"; a basis change the session after the signal closes at the last close before it;
  - a later pick of a name J still holds is bought by A alone and is not compared;
  - the trades in money: a flat trade neither won nor lost; an open position is not counted; the three largest gains' share and the result without them;
  - the page sections, their rows and the counts-only log.
- Hand mutants: 96 of 96 killed after the review fix below (the first run left 7 alive, all gaps in the cases, now closed).
- Paper book, rebound watch, manifest-pin, workflow and CI harnesses: 180 passed, 4 skipped. `ruff --select E9,F63,F7,F82`: clean. Workflow audit: 0 errors, 0 warnings. The Render environment contract is unchanged.

## Review
Codex, P2 on the first commit: an entry both arms bought at different shares was left out of the comparison, correctly, but was then counted under "Bought by A only", although J had bought it too.

Fixed in the same change. The two "only" counts are now the difference of the two arms' filled entries, and an entry both bought at different shares is counted on its own line ("Left out: N entr(ies) both arms bought at different shares"). A case builds it from prices: J is out of its first name at an open and has the cash for ten shares of that morning's pick, A still holds the name and has the cash for three.

## How to read it when it has run
- **Too few orders for weeks.** 22 pick rows exist since 10 Nov and not all were bought. The A AGAINST J reading starts at 20 entries bought by both arms.
- **J is expected to lose more often and lose less.** The read-back's shape (fewer wins, smaller losses) is the hypothesis, not a result. What decides is the P/L on the same entries and the result without the three largest gains.
- **J's entries are not all of A's.** Once J holds a name longer than A, the two books differ in cash and in what they can buy; the whole-book row shows that difference, the A AGAINST J section removes it.

## Not covered
- **No live run yet.** The build machine cannot read the workbook or BigQuery from the shell. The first run on main after the merge writes the page; its log prints counts only.
- **One average length.** 21 sessions, fixed in the script. Other lengths are not tried: each one tried on the same picks makes the best of them look better than it is.
- **The sale is at the next open in every case.** A sell-on-close order entered minutes before the close would sometimes do better and sometimes worse; the page does not model it.

## Rollback
`git revert`: J and the two sections leave the page, the bars are read from 10 days before the first plan again, and A to F are as they are now. Or repository variable `TFB_PAPER_BOOK=off` (nothing read, nothing written).
