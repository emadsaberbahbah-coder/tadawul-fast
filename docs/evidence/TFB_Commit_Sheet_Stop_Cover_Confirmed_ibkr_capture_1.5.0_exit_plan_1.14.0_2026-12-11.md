# Commit sheet: a stop order is cover only when the broker confirms it (ibkr_capture 1.5.0, exit_plan 1.14.0, today_action_plan 1.16.1, 11 Dec 2026)

First change of the "protection after a fill" item. Built under the owner's standing instruction to go ahead with the recommended step.

## Why

Outside review R4 (ChatGPT, 11 December 2026), question B1, said of the broker-capture reader: it "keeps unknown statuses" and "can put the original size in place of a missing remaining size, which can overstate cover". Both were read in `scripts/ibkr_capture.py` 1.4.1 and are true:

- every order whose status was not one of six finished words (filled, cancelled, expired, inactive, rejected, API-cancelled) was a working order. A sell stop the broker was cancelling, one it had not accepted, and one whose status was a word the reader does not know all counted as full protection;
- a sell stop with no remaining size counted its whole size, so a stop of 100 shares of which 60 had filled covered 100.

A second gap was found while reading the consumers. The Exit Plan's stop check accepted a capture up to 30 hours old as evidence at any hour. In the middle of a US session, with the hourly capture missing, yesterday's orders stood for today's and the word could read ALIGNED.

The stop check's word is what the risk watch (1.1.0) e-mails on, so a wrong "covered" here is silence.

What was not changed, and why: the review asked for cover to be verified within five minutes of each fill from an independent fill feed. There is no fill feed. The broker capture arrives once an hour during the US and Saudi sessions; the Exit Plan reads it at minute 41 of each hour and the risk watch reads the Exit Plan's word every five minutes. That chain (capture, word, e-mail) is the reachable one, and it exists since the risk watch's 1.1.0. This change makes its word trustworthy; it does not make it faster.

## What changes

**`scripts/ibkr_capture.py` 1.4.1 -> 1.5.0 `[COVER-CONFIRMED]`.**

- A SELL stop is listed under `"stops"` only when its row states a status that names a working order (`NEW`, `SUBMITTED`, `PRESUBMITTED`, `PENDING_SUBMIT`, `WORKING`, `PARTIALLY`, `REPLACED`) and the shares it can still sell.
- The status words are those the workbook's own reader has required since `27_Decision_Pages_v2` 1.2.2 (`dp2OrderActive_`), with `REPLACED` counted as working, as that reader does for a listed order with shares left since 1.2.29: it is the broker's word for an order edited and still working. A test pins the two lists to each other.
- The shares a stop can still sell: its remaining size; without one, its size less what has filled; without that either, nothing is confirmed.
- A stop that fails either test goes under the new key `"stops_unsure"`: `{symbol: [(price or None, shares, why)]}`. It is not cover, and it is still an order that may sell. `why` is a fixed sentence with the status word reduced to capitals and underscores, at most 24 characters: it cannot carry a symbol, an amount or an account.
- A stop with nothing left to sell is dropped, as before.
- BUY orders and sell limits are read exactly as in 1.4.1: an order that may hold cash still holds it whatever its status. Every other key is unchanged.
- The read line gains a count ("2 stop order(s) not confirmed as working") only when there is one.

**`scripts/exit_plan.py` 1.13.2 -> 1.14.0.**

- The evidence carries the unconfirmed orders. The word is judged on confirmed stops alone, by the 1.13.x rule, which is kept as it was (`_stop_check_confirmed`).
- A row with an unconfirmed order says so in its sentence: "..., and IBKR also lists a stop order at 50.00 on 10 share(s) that the capture does not confirm as working (its status reads PENDING_CANCEL): it is not counted as cover - check it at the broker".
- One word changes: with no shares at the broker and no closing record, an unconfirmed order reads OVER COVERED instead of NOT AT IBKR, because if it works it could open a short. A confirmed order in that place already read so.
- Nothing added carries a `;`, an arrow or another page's cue (the rule of the 1.13.0 suite, extended to the new sentences).
- While a regular US session is open (weekdays 09:30 to 16:00 New York, the table the Today Action Plan already reads) the capture must be at most `TFB_EXIT_IBKR_SESSION_MAX_AGE_H` hours old: 2.5, the hourly capture with one of them missed. An older one makes every word NOT KNOWN with the reason. Outside a session the 30 hours stand, so the last capture of a session is evidence until the next one opens.
- The "Broker stop" column keeps its own rule and now reads confirmed stops only.
- No level, action, size, column or price of a row changes.

**`scripts/today_action_plan.py` 1.16.0 -> 1.16.1.**

- Its protection figures read `"stops"`, so an unconfirmed order no longer reads as protection.
- The one place that asks the opposite question, what may still sell on a position the broker closed today, reads both keys, as it did before the two were split.
- Review of this change (Codex P2): a share still held, whose only stop is unconfirmed, was told "No stop order is working ... place one ... for all N shares", and the unconfirmed order may still sell. The order is now carried on the holding and the step says to check it first: "No stop order is confirmed working at IBKR for <symbol>, and IBKR lists a stop order at <price> on <n> share(s) that the capture does not confirm as working (<why>). Check that order at IBKR first: if it is working, it is the stop on those shares - place another only on shares no order covers; if it is gone, place a stop at <stop> for all <N> shares." The same for a part cover. Every other step that places, raises or keeps a stop on such a share is preceded by one VERIFY step naming the order; a fully covered share with one more order in doubt gets that step too.
- Review of this change (Codex P2): the page judged its own capture under the 30-hour limit alone, so in a US session it could show ALIGNED from a capture the Exit Plan refuses. It now passes the same limit, read from the Exit Plan's own variable. A capture refused for that is too old to confirm any order, and the Exit Plan's word rests on the same capture or an older one, so the page shows NOT KNOWN as its own reading and names the word the Exit Plan read.

**`.github/workflows/exit_plan.yml` 1.14.0, `.github/workflows/today_action_plan.yml` 1.14.1.** Both map `TFB_EXIT_IBKR_SESSION_MAX_AGE_H` (default 2.5).

**`.github/workflows/ci.yml` 1.1.161.** Runs the new test file after the stop-check suite.

## A behaviour two older tests pinned

`tests/test_ibkr_capture.py` and `tests/test_today_action_plan.py` each asserted that a sell stop with status `PENDING_CANCEL` is cover. They were written for another point (Codex P1 on #972: a status is matched whole, so "partially filled" is not "filled"), and that point still holds: the order is still listed. Both now assert that it is listed under `"stops_unsure"` and is not cover. Version pins moved in twelve other test files and in `scripts/verify_deployment.py`; no other assertion changed.

## Checks

- `tests/test_stop_cover_confirmed.py`: 28 functions, 71 cases. Reader (statuses, remaining size, price, buys and limits unchanged, an order list in the broker's real shape, every symbol, price and count invented, the reason's contents, the read line), Exit Plan (evidence, each word with an unconfirmed order, no shares at the broker, the session clock in winter and summer time, the session limit and its rollback, two full runs of the page with the public log read back), Today Action Plan (protection, leftover orders, the check-first steps on full page runs, the session limit on full page runs), pins and lane.
- Related suites (capture, Exit Plan, Today Action Plan, Daily Plan, consistency check, cash cells): all pass.
- 58 undo checks, each removing or reversing one part of the change: 58 fail a test.
- Whole suite: see the pull request.

## Read-back after merge

1. The next hourly Exit Plan run (minute 41): the summary line counts the same words as the run before it, given the same orders. On 11 December every stop the broker listed was NEW or REPLACED and carried its remaining size: each is confirmed, so no word changes.
2. The read line of that run carries no "not confirmed" count.
3. On Monday 14 December, during the US session, the words are not NOT KNOWN while the hourly captures arrive.

## Rollback

`TFB_EXIT_IBKR_SESSION_MAX_AGE_H=30` restores the single 30-hour limit on both pages. The status rule has no switch: revert the commit.

## Not in this change

- A receipt per execution and an e-mail when the capture itself is late during a session (the risk watch does not e-mail on NOT KNOWN). Next.
- The stop-tolerance rule of the same review (question B4).
- The workbook's readers already require a working status; they are not touched.
