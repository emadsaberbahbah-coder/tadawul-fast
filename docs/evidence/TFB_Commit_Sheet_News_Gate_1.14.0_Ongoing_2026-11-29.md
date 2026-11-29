# Commit sheet: news_macro_gate 1.14.0 [ONGOING]: a war that was already in the news yesterday is not today's alarm

Date: Sun 29 Nov 2026, evening, Riyadh.

Owner's request (19:31): "if there is any update required let's do that". This follows the full review of the 19:21
workbook export.

## Why

Since 28 Oct the gate read NO_NEW_ENTRY on 157 of its 168 runs, and on 32 of 33 days. It never read GO. Its strongest
rule fires on a Gulf-anchored war situation graded 1 from three independent domains in 24 h. The Iran, Hormuz and Houthi
situations have met that every day for a month. A gate that is always shut carries no information:

- v_news_signal_eval read it as NO EDGE / BIASED on 16 Nov.
- The plan cannot learn from it.

## What

**The run reads its own log first.** Before the verdict, it reads the Drivers in `_News_Gate` for the 7 Riyadh days
before today (PURE `situation_history`). A situation (event type / anchor) named on at least 5 of those days is
ongoing.

**Ongoing:** CAUTION, not NO_NEW_ENTRY. The driver line reads, for example: "macro (ongoing 7 of 7 days, about 24
independent a day): ...".

**Surge:** still NO_NEW_ENTRY. A surge means today's independent domains reach both 1.5 x and +5 over the median of the
situation's days. The driver line reads, for example: "macro (surge: 40 vs about 24 a day): ...".

**Unchanged:**

- a new situation;
- the market rules (S&P 500 -3%, VIX 35);
- every other rule;
- the gate's tabs and columns.

**The history is kept whole.** Each run writes one row per situation it named to its own tab
`_News_Gate_Situations` (Run At, Run ID, Situation, Independent). The Drivers cell is cut at 1,500 characters, and a
situation cut from it would read as new the next day (Codex P2 on #1124). Days before that tab began are read from the
Drivers cells, and both readings are merged per situation and day.

A log that cannot be read gives no history, so the 1.13 rule applies.

**Modes.** `TFB_NEWS_ONGOING` is a repository Variable, passed by the workflow with default `on`:

- `observe`: the 1.13 verdict, plus a driver line "[observe] ongoing rule: ...".
- `off`: 1.13.2 exactly.

The gate stays observe-only: no plan obeys it.

## Replay on the gate's own log (168 runs, 28 Oct - 29 Nov; the 19:21 export)

| | Runs NO_NEW_ENTRY | Runs CAUTION | Days with a NO_NEW_ENTRY |
|---|---|---|---|
| 1.13.2 (as recorded) | 157 | 11 | 32 of 33 |
| 1.14.0 (replayed) | 86 | 82 | 22 of 33 |

The last two weeks, replayed:

- **16-23 Nov:** NO_NEW_ENTRY (the surges and the crash days).
- **24-27 Nov:** CAUTION every day.
- **28-29 Nov:** mixed, with Hormuz and Iran surging in some runs.

The verdict now varies, so v_news_signal_eval can measure it.

## Files

| File | Change |
|---|---|
| scripts/news_macro_gate.py | 1.13.2 -> 1.14.0 |
| .github/workflows/news_macro_gate.yml | 1.1.9: passes `TFB_NEWS_ONGOING` |
| scripts/verify_deployment.py | pin 1.14.0 |
| tests/test_news_gate_ongoing.py | new: O1-O8, 9 tests (O7-O8: the situations tab, a real run) |
| tests/test_news_macro_gate.py | the version pins, and the raise-rule hashes re-pinned with the reason |

## Evidence

`pytest` passes for tests/test_news_macro_gate.py, tests/test_news_gate_ongoing.py and every news, Today Action Plan,
verify-deployment and workflow suite: 1,014 tests and 49 subtests.

## Deploy

The next scheduled run on main uses it. Nothing to paste, and no secret.
