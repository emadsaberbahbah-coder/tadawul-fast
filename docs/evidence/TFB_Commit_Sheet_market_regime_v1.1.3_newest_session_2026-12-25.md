# Commit sheet - market_regime 1.1.3 [NEWEST-SESSION]

25 December 2026. The Daily Plan takes the market's state from the last completed US session, or it takes none.

## Why

Three rules of the plan follow the state of the US market: which states hold a new US buy (TFB_PLAN_REGIME), how large a
buy may be and how many names a cut may add (TFB_PLAN_STATE), and how wide the first stop is. `read()` promised "the label
of the last COMPLETED session". It gave the label of the last session it had found, up to five days old, and nothing
compared that session with the exchange's calendar.

The 18 cuts of the trading days from 1 to 24 December, from their own run logs:

| Cut of | State taken from | Last completed session |
|---|---|---|
| 16 of the 18 | the session before | the same |
| 16 December | 14 December (drawdown) | 15 December (drawdown) |
| 23 December | 21 December (stress, rising: a buy at the usual size) | 22 December (weak: no new US buy) |

So on 23 December the plan's rule was applied to the wrong day and answered the other way. The log showed the date and no
warning.

The cause is the provider: Yahoo can leave the row of a session empty for a day, and its two hosts do not always answer
alike. The Exit Plan met the same hole on 23 December at 21:41 UTC ("the S&P 500 fund has no close for the session of
2026-12-22"). Since 1.16.0 it refuses a state that stands on it. The Daily Plan did not.

## What changes

`scripts/market_regime.py`, `read()` only, which the Daily Plan alone calls:

1. The session wanted is the calendar's: `last_session(now)`, half days and closed days included.
2. A host whose answer lacks the completed bar of that session, or one of the 250 closes that a state reads, or holds them
   on two bases, is not the last word: the other host is asked (`evidence_gap`).
3. When neither host gives the whole window, the state is not read, and the log says what is missing. The plan's own rule
   for a state that was not read decides, as before (TFB_PLAN_STATE_UNREAD, cautious in the workflow: half the size, one
   new name).

`scripts/verify_deployment.py`: the pin; two older tests name the version. `tests/test_daily_plan_v1270_state.py`: one line
held the fault itself ("five days: a long weekend still reads"); it now asks for the newest session. Two fakes take the new
arguments.

## After the review of 5fe4943f (26 December; HOLD: 11 of the reviewer's 17 cases failed)

| Finding | What was wrong | What it does now |
|---|---|---|
| P1-1 | The first version filled an empty row of the newest session from the price in the head of the answer. With a quote of 701 at the first host the state was calm, while the second host held the completed bar at 683: weak, and a weak market holds every new US buy. The second host was not asked. A quote stamped after the reading was taken as well. | No quote stands for a close. `_own_close` is gone. A completed bar is asked of both hosts, and without one the state is not read. |
| P1-2 | At 21:06 UTC the VIX session is open until 21:15. Its live bar was set aside, rightly, and then put back from the quote by the fund's closing time. | Nothing puts it back. A VIX without the completed bar of the session is the VIX that was not read, as before. |
| P1-3 | The check of the 250 closes began at the first day that a host supplied: 249 or 51 closes passed, and a fall of 30 % from the high was not seen. One adjusted close was missing and its unadjusted one stood in its place: a market read as weak that was calm. | Every one of the 250 sessions that end on the wanted one is asked for, and all on one basis: each with its dividend adjustment, or an answer without any adjusted close. Else the other host is asked, and then the state is not read. |
| P2 | A 404 of the first host ended the reading; a 503 went on to the second. | The plan's reading asks the other host after either. The registered reader of the exits is as it was. |

`read_states()`, which the Exit Plan and the paper ledger read, is unchanged. Three older fixtures had 80 to 120 days of history and now have the 260 sessions of the exchange's calendar. The expectations of R7 and R8 that a quote gives a close are turned round.

## What does not change

The labels, their limits and every figure. `read_states()` and with it the Exit Plan. The fund closes that the sector
readings take. A VIX close that is missing: the other rules decide and the text says so, as before.

## Evidence

Nine tests of the reader's own. One of them writes 300 random histories, empties random rows at each host and gives random
quotes: a state that is given is the one of the whole series, figure for figure, and it is given whenever one host allows
it. The reviewer's suite stands byte for byte in `tests/test_market_regime_review_5fe4943f.py` (sha256 1ffe19fc...): all 17
pass. Fourteen seeded faults of the correction are each caught. The suites that read this file, the plan, the Exit Plan or
the pins pass (count in the request).

## Left open

`core/market_condition.py`, the engine's reading on Render, has the same gap: on 23 December its label was that of 21
December the whole day. A correction needs a deploy, so it belongs in recovery. For the plan it errs on the safe side: an
old label that holds nothing leaves the decision to the plan's own rule above, and an old label that holds keeps US names
off the list.

Rollback: git revert.
