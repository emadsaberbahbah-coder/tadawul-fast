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
2. An empty row of that session is filled from the head of the same answer, when its last trade is of the close or later
   (`_own_close`). On 24 December the head and the row of the fund held the same close.
3. A host whose answer still lacks one of the 250 closes that a state reads is not the last word: the other host is asked.
4. When a close is missing even then, the state is not read, and the log names the session. The plan's own rule for a state
   that was not read decides, as before (TFB_PLAN_STATE_UNREAD, cautious in the workflow: half the size, one new name).

`scripts/verify_deployment.py`: the pin; two older tests name the version. `tests/test_daily_plan_v1270_state.py`: one line
held the fault itself ("five days: a long weekend still reads"); it now asks for the newest session. Two fakes take the new
arguments.

## What does not change

The labels, their limits and every figure. `read_states()` and with it the Exit Plan. The fund closes that the sector
readings take. A VIX close that is missing: the other rules decide and the text says so, as before.

## Evidence

Five new tests. One of them writes 300 random histories, empties random rows at each host and gives random heads: a state
that is given is the one of the whole series, figure for figure, and it is given whenever one host allows it. Thirteen ways
of breaking the correction are each caught. The 182 suites that read this file, the plan, the Exit Plan or the pins: 7,418
passed, 18 skipped, none failed.

## Left open

`core/market_condition.py`, the engine's reading on Render, has the same gap: on 23 December its label was that of 21
December the whole day. A correction needs a deploy, so it belongs in recovery. For the plan it errs on the safe side: an
old label that holds nothing leaves the decision to the plan's own rule above, and an old label that holds keeps US names
off the list.

Rollback: git revert.
