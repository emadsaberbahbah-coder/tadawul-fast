# Commit sheet - opportunity_builder 1.31.1 [PCT-TEXT] (4 Dec 2026)

## Why
An outside audit for the owner (4 Dec 2026, "TFB Investment Pipeline Audit") found that the same engine forecast could be judged two ways. In its test the forecast floor was set to 5 %:
- given as the text "0.5%", the forecast was sized INVEST;
- given as the number 0.005, the same forecast was DO_NOT_INVEST.

Reproduced on main (d20d348f):

| Input | Converted to |
|---|---|
| "0.5%" | 50.0 |
| "-0.9%" | -90.0 |
| "1.49%" | 149.0 |
| "1.50%" | 1.5 |

The cause has two steps:
1. `_to_float` drops the "%" sign.
2. `_engine_roi_to_pct` then reads any value under 1.5 in absolute size as a fraction and multiplies it by 100.

The 1-day Percent Change in `_w52_eval` uses the same rule, so "-0.9%" became a -90 % shock.

Under the live cap rule (1.31.0, TFB_OPP_CAP_NO_NEW_MONEY=enforce by default), a 0.5 % forecast read as 50 % would be "at the cap" and get no new money.

**Live exposure, measured the same day:**
- The Sheets readers use UNFORMATTED_VALUE.
- The sheet holds the 12M ROI as a fraction: on all 7,491 US snapshot rows, the sheet value x 100 equals the percent.
- In 315 board seats since 31 Oct, the seat's engine ROI agreed with the decision ledger's percent within one point on 289, and no seat had a small forecast read as large.

So the defect was latent on the live path. It would act on any source that hands the builder percent text.

## What
- `_PctText`: a float subclass. A number read from text that carried "%" is one, so it is already a percent.
- `_to_float_pct_aware()`: returns a `_PctText` for such text, and otherwise exactly what `_to_float` returns.
- `_to_float` passes a `_PctText` through unchanged.
- `_engine_roi_to_pct` and the Percent Change in `_w52_eval` take a `_PctText` as already a percent.
- These reads now go through the aware parser:
  - `normalize_candidate` (engine_roi_12m_pct, pct_change_1d);
  - the REF-CONSERVATIVE read;
  - the pre-gate order mirror.
- Bare numbers follow the old rule, so every live input measured gives the same result as before.

Other changes:
- Version 1.31.1, with a dated WHY block.
- `scripts/verify_deployment.py`: the pin moves from 1.31.0 to 1.31.1.
- The version checks in `test_ob_cap_no_new_money.py`, `test_ob_research_quote.py` and `test_pf_custody_tier.py` accept 1.31.1.
- New `tests/test_ob_pct_text.py` (21 tests), added to the builder CI lane.

## Evidence
- `tests/test_ob_pct_text.py`: 21 passed. Every test file that imports the builder (30 files): 720 passed, 2 skipped.
- Hand mutants: 7 of 8 killed. The one left alive is equivalent: it tests `"%" in str(v)`, and the text of a number never holds "%".
- ruff (E9, F63, F7, F82): clean.

## Deploy
The builder runs on Render, so this takes effect only after the owner merges and redeploys.

## Rollback
Run `git revert`.
