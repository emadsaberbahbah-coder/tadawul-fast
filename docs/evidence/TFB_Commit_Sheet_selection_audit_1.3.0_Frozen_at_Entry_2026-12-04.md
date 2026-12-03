# TFB Commit Sheet — selection_audit 1.3.0 (sets frozen at entry)

Date: 2026-12-04 (Friday, night) · Lane: GitHub Actions (🚪 Selection Audit) · Gate: `TFB_SELECTION_AUDIT` (unchanged) · Observe only · No Render change · No rating, gate, plan or order changes.

## Why
The outside review of the decision pipeline is recorded in `docs/reviews/`: ChatGPT, round 2, 4 Dec 2026, with the owner. Step 1 of the agreed build order is "freeze ranks before joining outcomes". The review found an ordering defect in v1.2.0.

**The defect.** The read joined each name's later price and dropped the names without a usable one *before* it ranked names within their sector and cut them into fifths. Three kinds of name were dropped:
- no later row;
- a move beyond a factor of three;
- a price that was not a close.

A set chosen this way is chosen knowing which names will have a result. In a three-name check (A, B, C), the top two became B and C when A had no later price. At decision time the top two were A and B, and A's result is simply unknown.

**Measured on the archive, the four-week window of 1 Nov 2026.**
- The best-two-of-each-sector set had one seat refilled after the fact. Frozen at entry, it holds 22 names, of which 21 have a result and 1 is unresolved. Its result against SPY reads +1.58 points, against +1.29 with the refilled seat.
- The eligible pool has 4 of its 1,349 names unresolved.
- The overall score's top fifth has 3 unresolved names, and its bottom fifth 1.

Universe attrition is small (9 of 2,952 names). The review's point stands all the same: attrition across the universe does not measure the bias in a top-two set.

## What
`scripts/selection_audit.py` 1.3.0:
- **One cohort per window.** Every tradable name of the base snapshot forms the window's cohort. The later price is a **left** join, and a name without a usable one carries the reason: no later row, moved more than three times, or a price that was not a close.
- **Sets frozen at entry.** The eligible pool, the ranks within each sector and the fifths are computed on the whole cohort, before any result is known.
- **Unresolved names are kept, not replaced.** A name without a result stays in its set as unresolved. It is left out of the average and every share, and never replaced. Each group row carries `unres`, and `n` counts the names with a result.
- **The regular cuts are unchanged.** They read the names with a result, as before; their groups were always decided by the base snapshot alone.
- **The page and the log count the unresolved names by reason.** The 'stale' count of v1.2.0 is replaced by unresolved counts by reason:
  - in each latest window;
  - in a "Frozen at entry" line under the alternative sets and under the scoring check;
  - in the run log.

`verify_deployment.py` pins 1.3.0.

## Evidence
- `tests/test_selection_audit.py`: 17 tests, with F1 new: the ranks are computed on the whole cohort, the left join, unresolved names are counted and never averaged, and the page lines. The A1, P1, G1, N1 and V1 tests were updated for the reasons and the new counts.
- Hand mutants: 25 of 25 on the new code; the 37 still relevant from v1.2.0 are all killed.
- Review fix (Codex, P2): a set whose every name is unresolved arrives with 0 names and no average. It is now kept with `avg` None for the frozen-at-entry count and shown as the latest month with 0 names, but it is no month read and enters no average or comparison; a score fifth so arriving is read as absent, and a group of the latest window shows "N unresolved". Test `test_f1_a_set_whose_every_name_is_unresolved` (18 tests in all); 12 more hand mutants, all killed.
- The new SQL was run in BigQuery on the 1 Nov four-week and one-week windows, giving the figures above.
- Checks: ruff (E9, F63, F7, F82) clean; workflow audit 0 errors; manifest pin tests pass.

## Not covered
- **The pre-gate decision ledger (step 1b of the agreed order)** is a separate build. It records each row's rating rule, every gate verdict and the first binding gate, and the forecasts by horizon.
- **The base price must also be a close.** A name whose base price was not a close is unresolved; under v1.2.0 it was also left out.

## Rollback
`git revert`, or `TFB_SELECTION_AUDIT=off`.
