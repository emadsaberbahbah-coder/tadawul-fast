# exit_plan 1.16.0: the last close is read, or no action is given on an older one

23 December 2026. Found on the live system by a read-only check after the night's merges. No rule, level or size changes.

## What happened

The Exit Plan reviews every holding "after every close" and gives one action for a close, the same in every run on that close. The two
runs after the US close of 22 December (21:41 and 00:38 UTC) read that close: the market's state was "weak", and one holding read
TAKE PROFIT. At 04:31 UTC and again at 05:41 UTC the provider's daily chart carried, for the session of 22 December, an open, a high, a
low and a volume and **no close** - on every US share asked and on the market's fund (seen in the provider's own answer at 05:41 UTC:
nine symbols, all the same). Its own closing quote (`regularMarketPrice` at `regularMarketTime` 21:00 UTC) was whole.

`parse_chart` drops a bar without all four prices. So, with no word of it:

| | The runs after the close | The runs of 04:31 and 05:41 UTC |
|---|---|---|
| Daily bars to | 22 December | 21 December |
| US market state | weak on 22 December | in a shock and rising on 21 December |
| The holding | TAKE PROFIT | RAISE STOP, on the close before |
| The ledger row of the day | TAKE PROFIT, Bars To 22 December | replaced: RAISE STOP, Bars To 21 December, "TP1 Reached = yes" carried from the row it replaced |

The Today Action Plan copied the second reading, and the e-mail of the morning said it. The carried "yes" would also have kept the TAKE
PROFIT from being given again once the close came back: the ledger said it had been issued on an earlier close.

## What changes

| | Before | Now |
|---|---|---|
| The last daily bar has an open, a high, a low and no close | dropped: the page reads the close before | `[QUOTE-CLOSE]` it takes the provider's closing quote when that quote is of the same venue day and inside the day's range (0.1 %), unadjusted. The row says so and the page counts them. Not filled in: an older bar, a quote of another day, a price outside the range, a bar that has a close of its own (whatever it is worth), a bar whose day has a whole bar already |
| A US share whose completed bars end before the last session the exchange's calendar has closed | its action was that of the older close | `[LAST-CLOSE]` CHECK: "the close of D was not read: the daily bars end on D-1 - no action is given on an older close (it read ...)". A SELL that was due on a close never followed by a later one stays |
| A holding of any market whose bars end before a close the ledger already holds for it | the row of the later close was replaced by one of the older close | CHECK, and the ledger row of the later close stays: its action is the action again when that close is read |
| The market's states end before the last closed session | used as today's | not used: the state rule changes nothing in that run, as when the states are not read |
| A ledger row that says "TP1 Reached = yes" while its own highest close is under its entry + R | believed: TAKE PROFIT never given again | not counted (`tp1_issued`): TAKE PROFIT is issued on a close at or above the first target, so such a row was written on older bars. The row of 23 December is one; the action comes back with the close |

Switch: `TFB_EXIT_LAST_CLOSE` = on (default, and in both workflows) | observe (the words, no action or row changes) | off. The reading
of the ledger's word is the same in every mode. The receipt step lists the new setting with the others.

Readers that take the same close through `parse_chart`: `holding_read`, `market_regime`, the Daily Plan's bars. **Not in this change**, and
still dropping such a bar: `archive_market_series.parse_chart` (the market-series archive, `news_now`, the v6 capture and its January seal,
which are registered), `core/market_condition.py` (deployed by the owner), `score_selection_log`, `run_shadow_scorer`, `run_shadow_board`.

Tests: `tests/test_exit_plan_v1160_last_close.py` (Q1 to Q10: the provider's answer of that night, what is never filled in, an open
session, the three readers, the calendar's last close, the rule and its two modes, whole runs in the order of that night, the ledger as
that night left it, the states, the switch and the workflows). The older suites of the Exit Plan use bars that end weeks before their
clock: their fixture sets the switch off, and the rule has its own suite. Rollback: `TFB_EXIT_LAST_CLOSE=off`, or git revert.
