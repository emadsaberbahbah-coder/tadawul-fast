# exit_replay 1.0.0: would the system have sold?

Date: 22 Dec 2026. The owner asked on 22 Dec that every recommendation, bought or not, is read as if it had really happened, including whether the system would have sold it at a loss, and that today's rules are applied to past data and compared.

**What.** `scripts/exit_replay.py` takes every recommendation of the paper book and walks its sessions one by one with the Exit Plan's own function, `exit_plan.exit_levels()`. It sets three results side by side: held four weeks, sold by the rules, and SPY. It is the first part of the Replay Lab agreed with ChatGPT.

**The test is registered before its first published run:** `config/exit_replay_v1.json`, dated 22 Dec 2026.

| Convention | Value |
|---|---|
| Order of a session | A sale decided at the last close is done at the open. Then the stop works in the session. Then the rule reads the close. |
| First stop | From the bars before the entry only |
| Raised stop | Works from the next open; no stop is ever lowered |
| Ordinary dividend | Cash on the shares held at the close before, less 30 %. The order stays at its price as traded. |
| Split, special dividend, dividend above 3 % | The broker cancels the order. No stop works in that session. The rule's stop on the new basis works from the next open. |
| Stop slippage | 0.2 %; also 0 % and 0.5 %; gaps too |
| Cost | 0.3 % on every execution of the share; none for SPY |
| Cash after a sale | 0 % until the four weeks end |
| SPY while open | Follows the position; half of it is sold with the half |

The broker's rule was read on 22 Dec 2026 in Interactive Brokers' page on Good-Til-Canceled orders. The session without a stop and the new stop at the next open are model values.

**Two samples, never pooled**
- Exploratory: the replay's weeks from 30 October to 24 December 2026. It was partly looked at before these rules were fixed, so it only describes.
- Confirmation: the first 52 scheduled formation weeks from 31 December 2026. It gives counts only before 12 closed weeks, a description after them, a review of coverage and execution at 26, and one reading at 52. The sample is never extended.
- The reading is accepted when the mean of "rules less held" is above zero and the lower end of its 95 % interval is above zero in blocks of 4 and of 8 weeks.

**What cannot be told is unresolved and counted:** a missing bar or market state, a dividend of unknown kind while an order was working, a step in the prices without a listed cause (an exchange or a distribution of shares among them), a listed event that the prices do not show, or an outcome other than the paper book's own. The reading states how many there are, their share of the eligible ones, and the average they would need for the mean to be zero. It is made again with each unresolved episode at the lowest result of the resolved ones, and once more with each of them at -10 points, a value fixed with ChatGPT before any reading. A pass stands only if it survives both on its own, mean and lower ends alike; otherwise it is inconclusive. -10 points is a hard case, not a bound: a stop at -8 % followed by a rise to +12 % gives -20.

**What it is not.** News, forecasts, tender offers and the owner's holds are not replayed. There is no cash limit and no size. No live rule changes from it.

**Workflow.** `exit_replay.yml`, Saturday 10:53 UTC. It reads the archive and the provider's lists of dividends and splits (two requests a name) and writes no table. Kill switch: `TFB_EXIT_REPLAY=off`.

**Also changed.** `paper_recommendations` 1.4.3: one run hands its recommendations and scheduled weeks to its caller. What it reads, reports and records is the same.

**Checks**
- Known answers on invented prices: every step of a session, gaps, half sales, dividends, splits, both samples, the seal and the reading.
- On real prices, before the first run: 165 walks against an earlier separate script. 159 agree within 0.2 points. The other 6 all hold a dividend, which the registered rule treats another way (paid in cash, the order left as traded).

**Rollback.** Delete the workflow, or set `TFB_EXIT_REPLAY=off`. Nothing else depends on it.
