# Commit sheet - today_action_plan 1.20.2 [CALENDAR-WORDS] and 27_Decision_Pages_v2 1.4.17 [INCEPTION-TWR]

25 December 2026. Two statements on the owner's pages that were not so, found while reading his exported workbook page by
page. Words and one displayed figure: no decision, order, size, stop, gate, count, tab or record changes.

## 1. A name that waits for the calendar was said to have a low score

Since daily_plan 1.38.0 the reason "not ready:" opens two different kinds of sentences:

| The plan's reason | What is missing |
|---|---|
| `not ready: no 12-month forecast and no analyst target above the price` | the main page's score or target |
| `not ready: no valid score on the main page - ...` | the main page's score |
| `not ready: its next report is not known - ...` | the date of the next report, on the earnings calendar |
| `not ready: its next dividend is not known - ...` (the version under review) | the next dividend, on the dividend calendar |

`_REASONS` had one pattern for all of them, so the table DO THE PAGES AGREE ON A NAME? gave the calendar's two the words of
the first: "the score or the target is missing or too low". On 25 December that stood beside eight of the table's twelve
names, each with a score over the plan's entry level. The table exists to give the owner the strong reason
for a difference between the pages, so a wrong reason is worse there than none.

The two calendar reasons now have words of their own, and they are read before every other pattern: what follows the
reason is the calendar's sentence, and it can name a report in some days, an ex-dividend date or a price, which later
patterns would take for their own rules.

The final decision of a name that is not a pick put "waiting for" before any reason: "Not today's pick: waiting for not
ready: ...", "... waiting for already held". It now gives the plan's reason as it stands.

## 2. The return since inception stood still

The tile RETURN (TWR) of Portfolio_Decision_v2 shows the return since the first day of `_IBKR_NAV_History` and, beside it,
the return since inception. The first is computed from that tab, which `scripts/ibkr_history.py` writes every day. The
second was read from a cell of `_IBKR_Account` that was typed on 17 October; nothing writes it. The column of
`_IBKR_NAV_History` is the broker's cumulative return since inception itself, so its last row is the figure the tile needs.

`apps_script/` is a copy: the live page changes only when the file is pasted into the workbook's script project.

## What changes

| File | Change |
|---|---|
| `scripts/today_action_plan.py` | `_REASONS`: two patterns first; `final_decisions()`: the sentence of a name that is not a pick; 1.20.2 |
| `apps_script/27_Decision_Pages_v2.gs` | `twrInception` = the last row of the broker's series; 1.4.17 |
| `scripts/verify_deployment.py` | the page's version |
| `tests/js/dp2_history.js`, `dp2_edits_v14170.json` | 1.4.16 is rebuilt from the new file by three enumerated hunks, SHA-256 pinned |

## Checks

| Check | Result |
|---|---|
| The reasons in the owner's own record of the plan | every kind reads the words of its own rule; before, one kind of fourteen did not |
| Twelve sentences the calendar can write, most with a word that another pattern looks for | the calendar's words, STRONG as before |
| "Not ready" texts read from the plan's source, here and on the stack under review | each kind has its own words; a new kind fails the test |
| The same book under the old patterns | one row differs |
| `tests/test_dp2_v14170_inception_twr.js` | 14 of 14; one cell of one page differs from 1.4.16; the typed cell is read by nothing |
| Every older harness of the page script | passes on the rebuilt files |
| Seeded faults | 9 of 9 in the Python change and 6 of 6 in the page script are caught |

Rollback: git revert; for the page script, Project History -> 1.4.16.
