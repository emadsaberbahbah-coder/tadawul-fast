# Commit sheet - 27_Decision_Pages_v2 1.4.16 [EVIDENCE-REST]: the Model evidence tile is read against the rest of the list

Date: 2026-12-16. Display only.

## Why

The owner pasted the Model evidence tile of Top_10_Investments_v2 on 16 Dec at 16:13 Riyadh ("45.00% INVESTABLE hit rate, matured records · since 2026-11-10: 26.3% (n 391) · targets of the last 30 days: 30.9% (n 947)") and asked whether the learning curve is going down. Offered a second figure that compares the label with the rest of the list, he answered: go with the best recommended way.

The tile counts the INVESTABLE calls whose price was higher at the target date. That share follows the market. Read from the archive that afternoon, by target week and for the names outside the Saudi market:

| Target week | INVESTABLE up | Rest of the list up |
|---|---|---|
| 12 Oct | 59.4% | 47.2% |
| 19 Oct | 59.1% | 48.4% |
| 26 Oct | 63.3% | 51.7% |
| 2 Nov | 59.6% | 48.6% |
| 9 Nov | 53.4% | 47.5% |
| 16 Nov | 27.7% | 28.9% |
| 23 Nov | 38.3% | 36.1% |
| 30 Nov | 35.2% | 41.6% |
| 7 Dec | 28.8% | 27.4% |

The US index fell 8.6% in the week of 16 Nov. Both lines fell with it, and the gap between them closed. The tile showed the fall and could not show the gap.

## What changes

Top_10_Investments_v2 only.

1. The tile's text gains one part after the recent figure:
   `· against the rest of the list, like for like: <gap> pts (<reading>; n <records>[ of <the window's>], <names> names)`.
2. The chart "Hit rate by engine label" gains two bars after the INVESTABLE bars: the label's matched records of the window, and the rest of the list. Its title says what like for like means.

## The rule

- The window is the tile's own recent window (DP2_EVIDENCE_RECENT_DAYS, 30 days by default).
- A record of the label is one the tile already counts: matured, INVESTABLE, WIN or LOSS, target date in the window. It needs a Realized ROI %.
- It is set beside the matured records without the label that share its market (the symbol's suffix), its horizon and its target week (Monday to Sunday). Fewer than 5 such records: the record is left out, and the tile shows "n 792 of 947".
- On both sides a record rose when its Realized ROI % is above zero.
- The gap is the share of the label's records that rose, less the mean share of their groups.
- The reading is a yardstick, not a test. "Within noise" while the gap is inside twice sqrt(p(1-p)/names), where p is the rest's share and a name is counted once because its records overlap. "Outside noise" beyond it. "Too few names to read" under 10 names.

## Switch and rollback

Script Property `DP2_EVIDENCE_REST`: default on; `0`, `off`, `false` or `no` gives the 1.4.15 page exactly. It is also off when the recent window is off. Rollback: set it to `off`, or Project History -> 1.4.15.

## What does not change

No rank, seat, size, gate, order, alert or e-mail. Portfolio_Decision_v2 is untouched. The tile's big figure and its other two figures are as before.

## Files

| File | Change |
|---|---|
| `apps_script/27_Decision_Pages_v2.gs` | 1.4.16: nine enumerated hunks, 105 lines, seven functions added, none removed. |
| `tests/js/dp2_edits_v14160.json` | The nine hunks, so the 1.4.15 file can be rebuilt. |
| `tests/js/dp2_history.js` | `v14150Source`, SHA-256 pinned; the older harnesses chain through it. |
| `tests/test_dp2_v14150_pick_place.js` | Reads the 1.4.15 file rebuilt (one line). |
| `tests/test_dp2_v14160_evidence_rest.js`, `.py` | The harness for this version and its pytest wrapper. |

## Checks

- `tests/test_dp2_v14160_evidence_rest.js`: 16 of 16. Seven checks run twice with one digest; 41 deliberate changes to the script, each caught.
- Against the 1.4.15 build on five invented logs: one cell of the page differs (the tile's text), the hit-rate chart's title and range, and the rows of its data block. Every other sheet, the return, the logs, the e-mails and the number of calls are equal.
- With the property off, the recent window off, no Target Date column, or nothing of the label in the window: the 1.4.15 build, cell for cell and call for call.
- The 1.4.15, 1.4.14 and 1.4.4 harnesses still pass on the files rebuilt from this one.

## Deployment

Apps Script is not deployed from the repository. The file is pasted into the project after the merge; until then the live page is 1.4.15.
