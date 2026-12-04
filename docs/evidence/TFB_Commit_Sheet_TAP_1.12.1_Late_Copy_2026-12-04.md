# Commit sheet: Today Action Plan 1.12.1 [LATE-COPY] [AT-THE-STOP]: a late copy is not a disagreement; the stop-under step has its own chip

Date: Fri 4 Dec 2026, evening, Riyadh.

The owner asked at 21:54 for a full audit of the day's updates. The audit found this on the live page.

## Why

At 21:22 NMM.US went from BUY to WAIT: its price, 86.47, was above the entry zone (up to 86.42). The runs of 21:22
and 21:42 then read:

| Part of the page | What it said |
|---|---|
| PAGES tile | DISAGREE - do not buy: NMM.US |
| Step | Do not buy NMM.US from Top_10_Investments_v2: it reads WAIT here. |
| The step's levels | shown there: 9 shares, 2,917 SAR |
| The step's reason | Orders come from this page only. The Top 10 pages size from their own rules and times; the Daily Plan is the one cut for the day. |

Since 1.11.0 the v2 page's 'Alloc SAR' / 'Buy qty' are a copy of this page's order, written when the v2 page is
built. The 9 shares were this page's own BUY of the hour before. No second rule sized anything, so "disagree" and
"their own rules" were wrong words for it.

## What

When the only sized ticket for a name this page does not buy is the v2 page's copy:

- The PAGES tile reads "COPY IS LATE - Top_10_Investments_v2 still shows this page's earlier order - do not buy from
  it: NMM.US". The tone stays red: the owner reads the v2 page, and it must not be bought from.
- The step stays, with the same first sentence. Its levels read "still shown there: 9 shares, 2,917 SAR - this page's
  earlier order".
- The step's reason says the v2 page copies this page's order when it is built, that its next build replaces it, and
  that this is one decision shown late.

Unchanged:
- A ticket the main Top 10 page sizes on its own, or a v2 page that is not a copy, reads DISAGREE as before.
- A late copy beside a real disagreement, or beside another page's SELL, reads DISAGREE.
- The alignment row, the decision, Final_Decisions and the control status.

Switch: `TFB_TAP_LATE_COPY` = on (default) | off (= 1.12.0).

Not fixed here: the v2 page itself still shows the earlier BUY until its next build. Closing that gap is a change to
the v2 page's builder (Apps Script), listed in the audit of 4 Dec.

## [AT-THE-STOP]: the chip of the 1.12.0 step

The first live run of 1.12.0, at 22:22, showed its new step for AX.US correctly worded but under the chip RAISE STOP.
The step carried no kind of its own, and its urgency of 2.0 falls in the family whose chip is RAISE STOP. The chip
contradicted the sentence under it, which says that a stop there would be a sale.

The step now has its own kind, `atstop`, and its chip reads AT THE STOP in the same colour. Its sentence, levels,
urgency and place in the order are unchanged.

## Also in this change

`tests/test_scoring_score_only_hold.py` joins the lean lane of `ci.yml` (1.1.129). It covers the
`SCORING_SCORE_ONLY_FALLBACK` switch of `core/scoring.py` 5.12.0 and ran only in the whole suite, which is advisory:
PR #1176 was merged 6 minutes before that suite finished.

`tests/test_ticket_parity.py` (new, 2 tests) holds the ticket rule of the Daily Plan (`ticket_fault`) and of the Today
Action Plan (`ticket_problem`) to one result over 38,416 tickets. The rule is written twice; nothing tied the two.

## Files

| File | Change |
|---|---|
| scripts/today_action_plan.py | 1.12.0 -> 1.12.1 |
| .github/workflows/today_action_plan.yml | 1.9.0 -> 1.10.0, `TFB_TAP_LATE_COPY` |
| .github/workflows/ci.yml | 1.1.128 -> 1.1.129: three test files in the lean lane |
| tests/test_ticket_parity.py | new: 2 tests |
| scripts/verify_deployment.py | the version pin |
| tests/test_tap_v1121_late_copy.py | new: 11 tests (9 for the late copy, 2 for the chip) |
| tests/test_today_action_plan.py, test_tap_v1100_order_size.py, test_tap_v1101_duplicate.py, test_tap_v1120_stop_under.py | version checks compare versions as numbers |

## Evidence

- `tests/test_tap_v1121_late_copy.py`: 11 passed. `tests/test_ticket_parity.py`: 2 passed.
- Every suite that imports the Today Action Plan: 291 passed.
- Hand mutants: 22 of 22 killed.
- ruff (E9, F63, F7, F82): clean. Workflow audit: 0 errors, 0 warnings.

## Deploy

No deploy step. The page runs from GitHub Actions on main.
