# exit_replay 1.0.0: would the system have sold?

Date: 22 Dec 2026. The owner asked on 22 Dec that every recommendation, bought or not, is read as if it had really happened, including whether the system would have sold it at a loss, and that today's rules are applied to past data and compared.

**What.** `scripts/exit_replay.py` takes every recommendation of the paper book and walks its sessions one by one with the Exit Plan's own function, `exit_plan.exit_levels()`. It sets three results side by side: held four weeks, sold by the rules, and SPY. It is the first part of the Replay Lab agreed with ChatGPT.

**The test is registered before its first run:** `config/exit_replay_v1.json`, dated 22 Dec 2026.

| Convention | Value |
|---|---|
| Order of a session | A sale decided at the last close is done at the open. Then the stop works in the session. Then the rule reads the close. |
| First stop | From the bars before the entry only, on the basis of the entry's open |
| Raised stop | Works from the next open; no stop is ever lowered |
| Ordinary dividend | Cash on the shares held at the close before, less 30 %. The order stays at its price as traded. |
| Split, special dividend, dividend above 3 % | The broker cancels the order. No stop works in that session. The rule's stop on the new basis works from the next open. |
| Stop slippage | 0.2 %; also 0 % and 0.5 %; gaps too |
| Cost | 0.3 % on every execution of the share; none for SPY |
| Cash after a sale | 0 % until the four weeks end |
| SPY while open | Follows the position. Half of it is sold with the half. A stop filled at the open sells it at the open. |

The broker's rule was read on 22 Dec 2026 in Interactive Brokers' page on Good-Til-Canceled orders. The session without a stop and the new stop at the next open are model values.

**What it rests on**
- Prices: the source that the paper book used, and only while that source still gives the entry and the exit or mark that the book recorded.
- Sessions: from twenty traded days before the entry to the sale or the end, each session of the exchange is a bar or a verified day without trading. On such a day nothing fills.
- Price basis: the listed dividends and splits that the prices confirm. The adjusted close confirms them within its rounding and is no price here.
- The rule: its settings are in the registry and the digest of its code is checked at every run. When the code changes, the replay stops until it is registered again.

What cannot be told is unresolved and counted by its cause. Held, sold by the rules, SPY and each other way of execution are told one by one, each with its own number of pairs.

**What it reads now, and what it does not**
- The formations from 30 October to 24 December 2026 are described. They were partly looked at before these rules were fixed.
- Every later formation is counted only. No return of it is printed or stored.
- The confirmation has not begun, and this version has no code for a reading. The registry holds its criterion and what it needs first: an outcome ledger written once per episode, the code bound to it, one reservation for the one final reading, and the coverage of buys that only the daily tables price.

**ChatGPT's review of 36349b71 (HOLD, nine findings).** Each one has its case as a test:

| Finding | Now |
|---|---|
| 1. A missing session hid a stop | Every session of the window, and the market state of the session right before the entry |
| 2. A stop filled on a day without trading | The book's dated evidence and every source's empty bars count in every source |
| 3. An entry of 100.005 for 100 moved the stop | The recorded entry and end, as the ledger itself compares them |
| 4. Rounding of adjusted closes removed a half sale | Basis from confirmed events only |
| 5. A stop at the open sold SPY at the close | Sold at the open |
| 6. Currency, tiny specials, sums of decimals | US dollars only, visible in the prices, exact sums |
| 7. SPY's missing day removed the pair | Each comparison alone |
| 8. One pair in 52 weeks was accepted | No reading here. The registry asks for 30 pairs in 20 weeks and a verified record of every week |
| 9. A final reading every week | No reading here. The code of the rule is bound |

**ChatGPT's second review, of 99dd497a (HOLD, six findings).** Each has its case as a test too:

| Finding | Now |
|---|---|
| 1. A dividend after a sale changed it by a hair of rounding | A day's basis comes from the events to that day. Nothing after a sale is read, and untouched prices stay exact |
| 2. A halt that only the daily tables show, before the entry | The ledger hands over all their days without trading |
| 3. A dividend on a day without trading, just before the scheduled exit | Unresolved for the rules |
| 4. A weekend reading of the market's state | The state of the exact session before the entry |
| 5. A low a hair above the open, two splits on one day, `NaN/1`, a dividend as large as the price | The open is a trade; the others are unresolved |
| 6. The ledger's summary in this log | Silenced for this caller |
| Weeks with only unfilled recommendations; other ways without a primary pair | Counted apart; always listed |

**ChatGPT's third review, of a186f50b (HOLD, three findings).** Each has its case as a test: a missing high on the last day erased an earlier sale (each comparison now asks for its own fields only); a split without its terms erased the whole list (now it counts on its own day); two roundings of one price passed for a dividend of 0.0005 (the step itself must be above the rounding). Holdings, unfilled recommendations and entries that are not known are counted apart.

**ChatGPT's fourth review, of 0b362104 (HOLD, one finding and a smaller one).** A missing open on the day of the scheduled exit stopped the whole run; now it leaves only what was still held unresolved. A sale decided at a close needs the next open alone, as the scheduled exit does.

**What it is not.** News, forecasts, tender offers and the owner's holds are not replayed. There is no cash limit and no size. No live rule changes from it.

**Workflow.** `exit_replay.yml`, Saturday 10:53 UTC. It reads the archive and the provider's lists of dividends and splits (two requests a name) and writes no table. Kill switch: `TFB_EXIT_REPLAY=off`.

**Also changed.** `paper_recommendations` 1.4.3: one run hands its recommendations, its scheduled weeks and the daily tables' days without trading to its caller. What it reads, reports and records is the same.

**Checks**
- 65 tests on invented prices.
- On real prices, before the first run: 129 walks against an earlier separate script. 124 agree within 0.2 points. The other 5 hold a dividend, which the registered rule treats another way (paid in cash, the order left as traded). None was unresolved.

**Rollback.** Delete the workflow, or set `TFB_EXIT_REPLAY=off`. Nothing else depends on it.
