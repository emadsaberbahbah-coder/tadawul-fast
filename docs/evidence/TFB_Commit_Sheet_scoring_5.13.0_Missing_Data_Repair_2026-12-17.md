# Commit sheet - core/scoring.py 5.13.0: a repair for missing inputs, switched off

Date: 2026-12-17. Default off. With the switch off the scorer is 5.12.0 to the digit.

## Why

Two reviews of scorer 5.12.0 on 17 Dec, Claude's and ChatGPT's, found that a row which knows less can score more. ChatGPT asked for a repair to be prepared now, disabled by default, with regression tests for a missing whole family, a weak ratio removed from a partial family, and a missing growth figure. The owner's instruction of the same day was to find the weakest area in the calculations and improve it.

## The fault, on invented rows scored by 5.12.0

| Change to a complete row | Quality | Overall | Label |
|---|---|---|---|
| Nothing (every input present) | 74.53 | 70.73 | BUY |
| Every financial ratio removed | 89.00 | 73.57 | BUY |
| Return on assets set to 2% | 69.03 | 69.65 | BUY |
| That 2% return on assets removed | 75.95 | 71.01 | BUY |
| Revenue growth set to -20% | 74.53 | 63.38 | REDUCE |
| That -20% revenue growth removed | 74.53 | 71.68 | BUY |

Three places cause it:

1. A row with no financial ratio takes the data-quality proxy alone as its quality score.
2. An absent ratio is skipped in the financial blend, so the ratios that remain carry its weight.
3. An absent growth score is dropped from the overall blend, and its 15% is shared among the other components.

## The rule

`SCORING_MISSING_DATA_REPAIR=on`: an absent input counts at the floor of its range.

- **Quality.** The financial blend always carries its full set: ROE 0.28, ROA 0.22, operating margin 0.22, net margin 0.18 and, outside banks and REITs, debt to equity 0.10. An absent ratio counts as 0.0. An absent revenue growth takes the revenue-collapse haircut at its floor (x0.55), as the worst growth would.
- **Overall.** An absent quality or growth score keeps its weight and counts as 0.0. The published `quality_score` and `growth_score` of such a row stay empty.
- **Tag.** The row carries `absent_inputs_floored:<names>` in `scoring_errors`.

The same rows with the switch on:

| Row | Quality | Overall | Label |
|---|---|---|---|
| Every input present | 74.53 | 70.73 | BUY |
| Every financial ratio removed | 44.50 | 64.84 | REDUCE |
| The 2% return on assets removed | 69.03 | 69.65 | BUY |
| The -20% revenue growth removed | 40.99 | 54.36 | REDUCE |

## Why the floor and not a neutral value

The floor is the only value under which removing an input can never raise a score. A neutral 0.5 still rewards the removal of any ratio that scored below it: the 2% return on assets above scores 0.0, so replacing it with 0.5 would lift the row.

## Why it must stay off for now

The floor is severe. The archive does not hold return on equity or return on assets, so nobody has counted how often the providers leave them empty. If a ratio is rarely supplied, the rule would pull every name's quality down together and tell names apart no better than before. The switch is to be considered only after the absence of each ratio has been counted on live rows, by sector and by label. In the latest snapshot of 1,894 US names (market value of 2 billion USD or more, price of 5 USD or more), 4 lack both margins and debt to equity and 52 lack revenue growth; the two return ratios are unknown.

## What does not change

- With the switch off: every score, label and reason. The ten fixture rows are pinned to the values 5.12.0 gave.
- In both modes: valuation, momentum, opportunity, technical, risk, confidence and the forecast; whether a row has enough inputs to be scored at all; the debt-to-equity exemption of banks and REITs.
- No workflow sets the switch. Render is not deployed by this change.
- The matched v5 baseline of the score v6 shadow protocol stays the unrepaired 5.12.0 score.

## Tests

`tests/test_scoring_missing_data_repair.py`, 13 tests:

| Test | What it holds |
|---|---|
| M2 | Off: the ten rows score as recorded on 5.12.0. Unknown words read as off. |
| M3 | The fault as 5.12.0 has it. |
| M4 | On: a row with every input is unchanged, field by field. |
| M5 | On: a whole missing family scores as the worst ratio does. |
| M6 | On: a weak ratio removed no longer lifts the row. |
| M7 | On: a missing revenue growth no longer turns REDUCE into BUY. |
| M8 | On: over 300 seeded rows, removing any one input never raises quality or the overall score. Off, the same sweep finds more than 100 raises. |
| M9 | Debt to equity is not expected of a bank or a REIT. |
| M10 | Both modes: a row with one thin component stays unscored. |
| M11 | The tag appears only with the switch on, on a scored row. |
| M12 | The other components are the same in both modes. |

Eight wrong versions of the repair were each caught by these tests: the switch on by default, a neutral value in place of the floor, no haircut floor for growth, the growth weight not kept, debt to equity expected of banks, the sufficiency rule counting floored weight, the tag written with the switch off, and a changed off path.

## Files

| File | Change |
|---|---|
| `core/scoring.py` | 5.13.0. Two functions added (`_missing_data_repair_enabled`, `_absent_fundamental_inputs`), none removed. |
| `scripts/verify_deployment.py` | Manifest pin 5.12.0 -> 5.13.0. |
| `tests/test_scoring_missing_data_repair.py` | New. |
| `tests/test_scoring_score_only_hold.py`, `tests/test_de_label_truth.py` | Version pins. |
| `.github/workflows/ci.yml` | The new test joins the lean lane. |

## Deploy

Render still runs 5.12.0 until the owner deploys. Because the switch is off, a deploy of 5.13.0 changes one thing on the pages: the source tag reads `scoring.py v5.13.0`.

## Rollback

Leave `SCORING_MISSING_DATA_REPAIR` unset: the scorer is 5.12.0 in behaviour. To remove the code, revert this commit.

## Not in this change

The same sharing-out of weight happens when valuation, momentum or opportunity is absent. It is left as it is here and belongs with the availability counts. Research only; this is not advice to trade.
